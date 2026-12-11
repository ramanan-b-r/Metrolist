package com.metrolist.shared.viewmodels

import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.db.entities.SearchHistory
import com.metrolist.shared.db.entities.toSongItem
import com.metrolist.shared.model.AlbumItem
import com.metrolist.shared.model.ArtistItem
import com.metrolist.shared.model.PlaylistItem
import com.metrolist.shared.model.SearchFilter
import com.metrolist.shared.model.SearchResultPage
import com.metrolist.shared.model.SearchSuggestions
import com.metrolist.shared.model.SearchSummary
import com.metrolist.shared.model.SearchSummaryPage
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.YTItem
import com.metrolist.shared.model.isVideoSong
import org.koin.mp.KoinPlatform
import kotlin.math.abs
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource

internal object SearchPersonalizer {
    private const val MAX_DB_SEARCH_HISTORY = 200
    private const val MAX_PERSONAL_SONG_INDEX = 500
    private val PERSONAL_INDEX_TTL = 30.seconds
    private val UNOFFICIAL_VARIANT_TOKENS =
        listOf("slowed", "reverb", "sped up", "nightcore", "karaoke", "8d", "1 hour", "cover", "lyrics")

    private var cachedPersonalSongs: List<IndexedPersonalSong> = emptyList()
    private var cachedPersonalSongsMark: TimeMark? = null

    private data class IndexedPersonalSong(
        val song: SongItem,
        val normTitle: String,
        val normArtists: String,
        val combinedWords: List<String>,
        val priorityRank: Int,
    )

    private fun databaseOrNull(): MusicDatabase? =
        runCatching { KoinPlatform.getKoin().get<MusicDatabase>() }.getOrNull()

    suspend fun loadDbSearchHistory(limit: Int = MAX_DB_SEARCH_HISTORY): List<String> {
        val db = databaseOrNull() ?: return emptyList()
        return runCatching {
            db.dao().recentSearchQueries(limit).distinctBy(String::lowercase)
        }.getOrDefault(emptyList())
    }

    suspend fun recordDbSearchHistory(query: String) {
        val trimmed = query.trim()
        if (trimmed.isEmpty()) return
        val db = databaseOrNull() ?: return
        val _ =
            runCatching {
                db.dao().deleteSearchHistoryByQuery(trimmed)
                db.dao().insert(SearchHistory(query = trimmed))
            }
    }

    suspend fun deleteDbSearchHistory(query: String) {
        val db = databaseOrNull() ?: return
        val _ = runCatching { db.dao().deleteSearchHistoryByQuery(query) }
    }

    suspend fun clearDbSearchHistory() {
        val db = databaseOrNull() ?: return
        val _ = runCatching { db.dao().clearSearchHistory() }
    }

    private suspend fun getPersonalSongIndex(): List<IndexedPersonalSong> {
        val mark = cachedPersonalSongsMark
        if (mark != null && mark.elapsedNow() < PERSONAL_INDEX_TTL && cachedPersonalSongs.isNotEmpty()) {
            return cachedPersonalSongs
        }
        val db = databaseOrNull() ?: return emptyList()
        val songs =
            runCatching {
                db.dao().allPersonalSongs(MAX_PERSONAL_SONG_INDEX).map { it.toSongItem() }
            }.getOrDefault(emptyList())
        val indexed =
            songs.mapIndexed { idx, song ->
                val normTitle = normalizeText(song.title)
                val normArtists = song.artists.joinToString(" ") { normalizeText(it.name) }.trim()
                val words =
                    (normTitle.split(' ') + normArtists.split(' '))
                        .filter { it.isNotEmpty() }
                        .distinct()
                IndexedPersonalSong(
                    song = song,
                    normTitle = normTitle,
                    normArtists = normArtists,
                    combinedWords = words,
                    priorityRank = idx,
                )
            }
        cachedPersonalSongs = indexed
        cachedPersonalSongsMark = TimeSource.Monotonic.markNow()
        return indexed
    }

    suspend fun searchLocalPersonalSongs(
        query: String,
        limit: Int = 10,
    ): List<SongItem> {
        val normQuery = normalizeText(query)
        if (normQuery.isEmpty()) return emptyList()
        val index = getPersonalSongIndex()
        if (index.isEmpty()) return emptyList()
        val queryTokens = normQuery.split(' ').filter { it.isNotEmpty() }

        return index
            .mapNotNull { entry ->
                val matchScore = scoreFuzzyMatch(normQuery, queryTokens, entry)
                if (matchScore <= 0) {
                    null
                } else {
                    entry.song to (matchScore * 1000 - entry.priorityRank)
                }
            }.sortedByDescending { it.second }
            .take(limit)
            .map { it.first }
    }

    suspend fun loadTopPersonalArtists(limit: Int = 60): Set<String> {
        val db = databaseOrNull() ?: return emptySet()
        return runCatching {
            db.dao().topPersonalArtistNames(limit).mapTo(mutableSetOf(), ::normalizeText)
        }.getOrDefault(emptySet())
    }

    fun mergeLocalSuggestions(
        query: String,
        remote: SearchSuggestions?,
        searchHistory: List<String>,
        localSongs: List<SongItem>,
    ): SearchSuggestions {
        val normQuery = normalizeText(query)
        val queryTokens = normQuery.split(' ').filter { it.isNotEmpty() }
        val matchingHistory =
            if (normQuery.isBlank()) {
                emptyList()
            } else {
                searchHistory
                    .mapNotNull { historyItem ->
                        val normItem = normalizeText(historyItem)
                        val score = scoreTextFuzzy(normQuery, queryTokens, normItem)
                        if (score > 0) historyItem to score else null
                    }.sortedByDescending { it.second }
                    .map { it.first }
                    .distinctBy(String::lowercase)
                    .take(4)
            }
        val mergedQueries =
            (matchingHistory + remote?.queries.orEmpty())
                .distinctBy(String::lowercase)
        val mergedItems =
            (localSongs.take(4) + remote?.recommendedItems.orEmpty())
                .distinctBy(YTItem::id)
        return SearchSuggestions(
            queries = mergedQueries,
            recommendedItems = mergedItems,
        )
    }

    fun personalizeSummary(
        summary: SearchSummaryPage,
        query: String,
        localSongs: List<SongItem>,
        topArtists: Set<String>,
        fromHistoryTitle: String,
    ): SearchSummaryPage {
        if (localSongs.isEmpty() && topArtists.isEmpty() && summary.summaries.isEmpty()) return summary
        val localIds = localSongs.mapTo(mutableSetOf(), SongItem::id)
        val scoredLocal =
            localSongs
                .sortedByDescending { scoreItem(it, query, localIds, topArtists) }
                .take(5)
        val promotedIds = scoredLocal.mapTo(mutableSetOf(), SongItem::id)

        val rerankedExisting =
            summary.summaries.mapNotNull { shelf ->
                val deduped = shelf.items.filterNot { it.id in promotedIds }
                if (deduped.isEmpty()) return@mapNotNull null
                val ordered =
                    if (shelf.isTopResult) {
                        deduped
                    } else {
                        deduped
                            .withIndex()
                            .sortedByDescending { (idx, item) ->
                                scoreItem(item, query, localIds, topArtists) - (idx * 2)
                            }.map { it.value }
                    }
                shelf.copy(items = ordered)
            }

        val combined =
            if (scoredLocal.isNotEmpty()) {
                listOf(
                    SearchSummary(
                        title = fromHistoryTitle,
                        items = scoredLocal,
                        isTopResult = false,
                    ),
                ) + rerankedExisting
            } else {
                rerankedExisting
            }

        return summary.copy(summaries = combined)
    }

    fun personalizeFiltered(
        page: SearchResultPage,
        query: String,
        filter: SearchFilter,
        localSongs: List<SongItem>,
        topArtists: Set<String>,
    ): SearchResultPage {
        val localIds = localSongs.mapTo(mutableSetOf(), SongItem::id)
        val rerankedOnline =
            page.items
                .withIndex()
                .sortedByDescending { (idx, item) ->
                    scoreItem(item, query, localIds, topArtists) - (idx * 2)
                }.map { it.value }

        val mergedItems =
            if (filter == SearchFilter.SONG && localSongs.isNotEmpty()) {
                val sortedLocal =
                    localSongs.sortedByDescending { scoreItem(it, query, localIds, topArtists) }
                (sortedLocal + rerankedOnline).distinctBy(YTItem::id)
            } else {
                rerankedOnline
            }
        return page.copy(items = mergedItems)
    }

    private fun scoreFuzzyMatch(
        normQuery: String,
        queryTokens: List<String>,
        entry: IndexedPersonalSong,
    ): Int {
        // Tier 1: Direct exact / prefix / substring matches on title or artist
        when {
            entry.normTitle == normQuery -> return 400
            entry.normTitle.startsWith(normQuery) -> return 320
            entry.normTitle.contains(normQuery) -> return 250
            entry.normArtists == normQuery -> return 240
            entry.normArtists.startsWith(normQuery) -> return 210
            entry.normArtists.contains(normQuery) -> return 180
        }

        // Tier 2 & 3: Tokenized multi-word & typo-tolerant Damerau-Levenshtein match across title + artists
        if (queryTokens.isEmpty()) return 0
        var totalScore = 0
        for (token in queryTokens) {
            val tokenScore = bestTokenScore(token, entry.combinedWords)
            if (tokenScore == 0) return 0
            totalScore += tokenScore
        }
        return totalScore
    }

    private fun scoreTextFuzzy(
        normQuery: String,
        queryTokens: List<String>,
        normCandidate: String,
    ): Int {
        if (normCandidate.isEmpty()) return 0
        when {
            normCandidate == normQuery -> return 300
            normCandidate.startsWith(normQuery) -> return 220
            normCandidate.contains(normQuery) -> return 160
        }
        val words = normCandidate.split(' ').filter { it.isNotEmpty() }
        var total = 0
        for (token in queryTokens) {
            val s = bestTokenScore(token, words)
            if (s == 0) return 0
            total += s
        }
        return total
    }

    private fun bestTokenScore(
        token: String,
        words: List<String>,
    ): Int {
        var best = 0
        val maxEdits =
            when {
                token.length >= 7 -> 2
                token.length >= 4 -> 1
                else -> 0
            }
        for (word in words) {
            val score =
                when {
                    word == token -> 100
                    word.startsWith(token) -> 85
                    token.length >= 3 && word.contains(token) -> 65
                    maxEdits > 0 && abs(word.length - token.length) <= maxEdits -> {
                        val dist = damerauLevenshtein(token, word, maxEdits)
                        when (dist) {
                            1 -> 55
                            2 -> 35
                            else -> 0
                        }
                    }
                    else -> 0
                }
            if (score > best) best = score
        }
        return best
    }

    private fun damerauLevenshtein(
        a: String,
        b: String,
        maxDistance: Int,
    ): Int {
        val m = a.length
        val n = b.length
        if (abs(m - n) > maxDistance) return maxDistance + 1
        val dp = Array(m + 1) { IntArray(n + 1) }
        for (i in 0..m) dp[i][0] = i
        for (j in 0..n) dp[0][j] = j
        for (i in 1..m) {
            var rowMin = Int.MAX_VALUE
            for (j in 1..n) {
                val cost = if (a[i - 1] == b[j - 1]) 0 else 1
                var value =
                    minOf(
                        dp[i - 1][j] + 1,
                        dp[i][j - 1] + 1,
                        dp[i - 1][j - 1] + cost,
                    )
                if (i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1]) {
                    value = minOf(value, dp[i - 2][j - 2] + 1)
                }
                dp[i][j] = value
                if (value < rowMin) rowMin = value
            }
            if (rowMin > maxDistance) return maxDistance + 1
        }
        return dp[m][n]
    }

    private fun scoreItem(
        item: YTItem,
        query: String,
        localIds: Set<String>,
        topArtists: Set<String>,
    ): Int {
        var score = 0
        val normQuery = normalizeText(query)
        val normTitle = normalizeText(item.title)

        if (item.id in localIds) score += 500

        val artistNames =
            when (item) {
                is SongItem -> item.artists.map { normalizeText(it.name) }
                is AlbumItem -> item.artists.map { normalizeText(it.name) }
                is ArtistItem -> listOf(normTitle)
                is PlaylistItem -> listOfNotNull(item.author?.let(::normalizeText))
                else -> emptyList()
            }
        if (artistNames.any { it in topArtists }) score += 220

        if (normQuery.isNotEmpty()) {
            when {
                normTitle == normQuery -> score += 140
                normTitle.startsWith(normQuery) -> score += 70
                normTitle.contains(normQuery) -> score += 30
            }
            if (artistNames.any { it == normQuery || (normQuery.length >= 3 && normQuery.contains(it) && it.length >= 3) }) {
                score += 90
            }
        }

        if (item is SongItem) {
            if (!item.isVideoSong) score += 40
            val asksForVariant = UNOFFICIAL_VARIANT_TOKENS.any { normQuery.contains(it) }
            if (!asksForVariant && UNOFFICIAL_VARIANT_TOKENS.any { normTitle.contains(it) }) {
                score -= 90
            }
        }

        return score
    }

    private fun normalizeText(value: String): String =
        buildString(value.length) {
            var prevSpace = true
            for (ch in value.lowercase()) {
                if (ch.isLetterOrDigit()) {
                    append(ch)
                    prevSpace = false
                } else if (!prevSpace) {
                    append(' ')
                    prevSpace = true
                }
            }
        }.trim()
}
