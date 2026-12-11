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

internal object SearchPersonalizer {
    private const val MAX_DB_SEARCH_HISTORY = 200
    private val UNOFFICIAL_VARIANT_TOKENS =
        listOf("slowed", "reverb", "sped up", "nightcore", "karaoke", "8d", "1 hour", "cover", "lyrics")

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
        runCatching {
            db.dao().deleteSearchHistoryByQuery(trimmed)
            db.dao().insert(SearchHistory(query = trimmed))
        }
    }

    suspend fun deleteDbSearchHistory(query: String) {
        val db = databaseOrNull() ?: return
        runCatching { db.dao().deleteSearchHistoryByQuery(query) }
    }

    suspend fun clearDbSearchHistory() {
        val db = databaseOrNull() ?: return
        runCatching { db.dao().clearSearchHistory() }
    }

    suspend fun searchLocalPersonalSongs(
        query: String,
        limit: Int = 10,
    ): List<SongItem> {
        val trimmed = query.trim()
        if (trimmed.isEmpty()) return emptyList()
        val db = databaseOrNull() ?: return emptyList()
        return runCatching {
            db.dao().searchPersonalSongs(trimmed, limit).map { it.toSongItem() }
        }.getOrDefault(emptyList())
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
        val normalizedQuery = normalizeText(query)
        val matchingHistory =
            if (normalizedQuery.isBlank()) {
                emptyList()
            } else {
                searchHistory
                    .filter { normalizeText(it).contains(normalizedQuery) }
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
