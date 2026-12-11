package com.metrolist.shared.viewmodels

import com.metrolist.innertubex.utils.YouTubeUrlParser
import com.metrolist.shared.api.YouTubeRepository
import com.metrolist.shared.auth.isDelegationInstallationOf
import com.metrolist.shared.auth.isVisitorPublicationOf
import com.metrolist.shared.generated.resources.Res
import com.metrolist.shared.generated.resources.search_from_your_history
import com.metrolist.shared.model.SearchFilter
import com.metrolist.shared.model.SearchResultPage
import com.metrolist.shared.model.SearchSuggestions
import com.metrolist.shared.model.SearchSummaryPage
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.YTItem
import com.metrolist.shared.model.filterAvailableSearchFilters
import com.metrolist.shared.settings.BlockedContent
import com.metrolist.shared.settings.Settings
import com.metrolist.shared.state.GlobalYouTubeRepository
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.jetbrains.compose.resources.getString
import kotlin.time.Duration.Companion.milliseconds

class SearchViewModel(
    private val scope: CoroutineScope,
    private val repository: YouTubeRepository = GlobalYouTubeRepository.instance,
) {
    private val json = Json { ignoreUnknownKeys = true }
    private val _uiState = MutableStateFlow(SearchUiState())
    val uiState: StateFlow<SearchUiState> = _uiState.asStateFlow()

    private var sessionJob: Job? = null
    private var suggestionsJob: Job? = null
    private var searchJob: Job? = null
    private var filterJob: Job? = null
    private var prefetchJob: Job? = null
    private var loadMoreJob: Job? = null
    private var historySyncJob: Job? = null
    private var historyMutationJob: Job? = null
    private val historyMutationMutex = Mutex()
    private val searchHistoryRevisions = mutableMapOf<String, Long>()
    private val removedRemoteSearchQueries = mutableSetOf<String>()
    private var nextSearchHistoryRevision = 0L
    private var loadingContinuation: String? = null
    private var loadMoreGeneration = 0
    private val consumedContinuations = mutableSetOf<String>()
    private var unfilteredRecentSearchItems = emptyList<YTItem>()
    private var localSearchHistory = emptyList<String>()
    private var historySession = repository.sessionSnapshot()
    private val summaryCache = LinkedHashMap<String, SearchSummaryPage>()
    private val filteredCache = LinkedHashMap<Pair<String, SearchFilter>, SearchResultPage>()
    private val suggestionsCache = LinkedHashMap<String, SearchSuggestions>()

    init {
        sessionJob =
            scope.launch {
                repository.sessionFlow.collect { resetRemoteHistoryIfSessionChanged() }
            }
        scope.launch {
            BlockedContent.version.drop(1).collect {
                _uiState.update { it.copy(recentSearchItems = BlockedContent.filterItems(unfilteredRecentSearchItems)) }
                val state = _uiState.value
                val hideVideoSongs = Settings.shared.hideVideoSongs
                val hidePodcasts = Settings.shared.hidePodcasts
                val updatedState = state.clearUnavailableSearchFilter(hideVideoSongs, hidePodcasts)
                if (updatedState.selectedFilter != state.selectedFilter) {
                    filterJob?.cancel()
                    cancelLoadMore()
                    _uiState.update { it.clearUnavailableSearchFilter(hideVideoSongs, hidePodcasts) }
                    search(recordSearchHistory = false)
                } else {
                    _uiState.update {
                        it.copy(
                            searchSummary = it.unfilteredSearchSummary?.withoutBlockedSongs(),
                            filteredResults = it.unfilteredResults?.withoutBlockedItems(),
                        )
                    }
                }
            }
        }
        val saved = Settings.shared.searchHistory
        val history = SearchHistoryCodec.decode(saved)
        localSearchHistory = history
        if (history.isNotEmpty()) {
            _uiState.update { it.copy(searchHistory = history) }
        }
        if (saved.isNotBlank() && !SearchHistoryCodec.isJson(saved)) persistSearchHistory(history)
        scope.launch {
            val dbHistory = SearchPersonalizer.loadDbSearchHistory(MAX_SEARCH_HISTORY)
            if (dbHistory.isNotEmpty()) {
                val merged = (localSearchHistory + dbHistory).distinctBy(String::lowercase).take(MAX_SEARCH_HISTORY)
                localSearchHistory = merged
                _uiState.update { state ->
                    state.copy(searchHistory = (state.searchHistory + merged).distinctBy(String::lowercase).take(MAX_SEARCH_HISTORY))
                }
            }
        }
        unfilteredRecentSearchItems = loadRecentPlayedSearchSongs().orEmpty()
        _uiState.update { it.copy(recentSearchItems = BlockedContent.filterItems(unfilteredRecentSearchItems)) }
    }

    private fun persistSearchHistory(history: List<String>) {
        localSearchHistory = history
        Settings.shared.searchHistory = SearchHistoryCodec.encode(history)
    }

    fun onQueryChange(newQuery: String) {
        suggestionsJob?.cancel()
        searchJob?.cancel()
        filterJob?.cancel()
        prefetchJob?.cancel()
        cancelLoadMore()
        _uiState.update { queryChangeState(it, newQuery) }
        val trimmed = newQuery.trim()
        if (trimmed.isNotEmpty()) {
            suggestionsJob =
                scope.launch {
                    val localSongs = BlockedContent.filterItems(SearchPersonalizer.searchLocalPersonalSongs(trimmed, limit = 6))
                        .filterIsInstance<SongItem>()
                    val cacheKey = trimmed.lowercase()
                    val cachedRemote = suggestionsCache[cacheKey]
                    if (isCurrentSearchRequest(_uiState.value, newQuery, submitted = false)) {
                        val immediate =
                            SearchPersonalizer.mergeLocalSuggestions(
                                query = trimmed,
                                remote = cachedRemote,
                                searchHistory = _uiState.value.searchHistory,
                                localSongs = localSongs,
                            )
                        if (immediate.queries.isNotEmpty() || immediate.recommendedItems.isNotEmpty()) {
                            _uiState.update { state ->
                                state.copy(
                                    searchSuggestions =
                                        immediate.copy(
                                            recommendedItems = BlockedContent.filterItems(immediate.recommendedItems),
                                        ),
                                )
                            }
                        }
                    }
                    if (cachedRemote != null || trimmed.length < 2) return@launch
                    delay(120L.milliseconds)
                    val remote = repository.getSearchSuggestions(trimmed) ?: return@launch
                    putCached(suggestionsCache, cacheKey, remote, MAX_SUGGESTIONS_CACHE)
                    if (isCurrentSearchRequest(_uiState.value, newQuery, submitted = false)) {
                        val merged =
                            SearchPersonalizer.mergeLocalSuggestions(
                                query = trimmed,
                                remote = remote,
                                searchHistory = _uiState.value.searchHistory,
                                localSongs = localSongs,
                            )
                        _uiState.update { state ->
                            state.copy(
                                searchSuggestions =
                                    merged.copy(
                                        recommendedItems = BlockedContent.filterItems(merged.recommendedItems),
                                    ),
                            )
                        }
                    }
                }
        }
    }

    fun searchQuery(newQuery: String) {
        if (newQuery.isNotBlank()) {
            submitQuery(newQuery)
        } else if (newQuery.isEmpty()) {
            clearResults()
        }
    }

    private fun submitQuery(query: String) {
        suggestionsJob?.cancel()
        prefetchJob?.cancel()
        val defaultFilter = SearchFilter.SONG.takeIf { Settings.shared.searchDefaultToSongs }
        _uiState.update {
            it.copy(
                query = query,
                isQuerySubmitted = true,
                isSearching = true,
                searchFailed = false,
                searchSuggestions = null,
                searchSummary = null,
                unfilteredSearchSummary = null,
                selectedFilter = defaultFilter,
                unfilteredResults = null,
                filteredResults = null,
            )
        }
        if (defaultFilter != null) {
            searchFiltered(defaultFilter)
        } else {
            search(recordSearchHistory = !Settings.shared.pauseSearchHistory)
        }
    }

    fun search(recordSearchHistory: Boolean = false) {
        val currentQuery = _uiState.value.query
        if (currentQuery.isEmpty()) return
        if (recordSearchHistory) addSearchHistory(currentQuery)
        val pendingHistoryMutation = historyMutationJob.takeIf { recordSearchHistory }

        searchJob?.cancel()
        filterJob?.cancel()
        prefetchJob?.cancel()
        cancelLoadMore()
        val cacheKey = currentQuery.trim().lowercase()
        summaryCache[cacheKey]?.let { cached ->
            _uiState.update {
                it.copy(
                    isSearching = false,
                    searchFailed = cached.onlineSearchFailed,
                    hasSearched = true,
                    selectedFilter = null,
                    unfilteredResults = null,
                    filteredResults = null,
                    unfilteredSearchSummary = cached,
                    searchSummary = cached.withoutBlockedSongs(),
                )
            }
            return
        }

        searchJob =
            scope.launch {
                pendingHistoryMutation?.join()
                val fromHistoryTitle = runCatching { getString(Res.string.search_from_your_history) }.getOrDefault("")
                val localSongs = SearchPersonalizer.searchLocalPersonalSongs(currentQuery, limit = 10)
                val topArtists = SearchPersonalizer.loadTopPersonalArtists()
                if (localSongs.isNotEmpty() && isCurrentSearchRequest(_uiState.value, currentQuery, filter = null)) {
                    val instantSummary =
                        SearchPersonalizer.personalizeSummary(
                            summary = SearchSummaryPage(emptyList()),
                            query = currentQuery,
                            localSongs = localSongs,
                            topArtists = topArtists,
                            fromHistoryTitle = fromHistoryTitle,
                        )
                    _uiState.update {
                        it.copy(
                            isSearching = false,
                            searchFailed = false,
                            hasSearched = true,
                            selectedFilter = null,
                            unfilteredResults = null,
                            filteredResults = null,
                            unfilteredSearchSummary = instantSummary,
                            searchSummary = instantSummary.withoutBlockedSongs(),
                        )
                    }
                } else {
                    _uiState.update {
                        it.copy(
                            isSearching = true,
                            searchFailed = false,
                            hasSearched = true,
                            selectedFilter = null,
                            unfilteredResults = null,
                            filteredResults = null,
                        )
                    }
                }

                try {
                    val rawSummary =
                        repository.getSearchSummary(
                            currentQuery,
                            recordSearchHistory = recordSearchHistory,
                        )
                    val summary =
                        SearchPersonalizer.personalizeSummary(
                            summary = rawSummary,
                            query = currentQuery,
                            localSongs = localSongs,
                            topArtists = topArtists,
                            fromHistoryTitle = fromHistoryTitle,
                        )
                    if (!summary.onlineSearchFailed) {
                        putCached(summaryCache, cacheKey, summary, MAX_SUMMARY_CACHE)
                        prefetchCompanionSongs(currentQuery, localSongs, topArtists)
                    }
                    if (isCurrentSearchRequest(_uiState.value, currentQuery, filter = null)) {
                        _uiState.update { state ->
                            state.copy(
                                unfilteredSearchSummary = summary,
                                searchSummary = summary.withoutBlockedSongs(),
                                searchFailed = summary.onlineSearchFailed,
                                isSearching = false,
                            )
                        }
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    if (isCurrentSearchRequest(_uiState.value, currentQuery, filter = null)) {
                        if (localSongs.isEmpty()) clearResults()
                        _uiState.update { it.copy(isSearching = false, searchFailed = localSongs.isEmpty()) }
                    }
                }
            }
    }

    fun searchFiltered(filter: SearchFilter) {
        val currentQuery = _uiState.value.query
        if (currentQuery.isEmpty()) return
        val recordSearchHistory = !Settings.shared.pauseSearchHistory
        if (recordSearchHistory) addSearchHistory(currentQuery)
        val pendingHistoryMutation = historyMutationJob.takeIf { recordSearchHistory }

        filterJob?.cancel()
        searchJob?.cancel()
        prefetchJob?.cancel()
        cancelLoadMore()
        val cacheKey = currentQuery.trim().lowercase() to filter
        filteredCache[cacheKey]?.let { cached ->
            _uiState.update {
                it.copy(
                    isSearching = false,
                    selectedFilter = filter,
                    searchFailed = cached.onlineSearchFailed,
                    unfilteredResults = cached,
                    filteredResults = cached.withoutBlockedItems(),
                )
            }
            return
        }

        filterJob =
            scope.launch {
                pendingHistoryMutation?.join()
                val localSongs = SearchPersonalizer.searchLocalPersonalSongs(currentQuery, limit = 10)
                val topArtists = SearchPersonalizer.loadTopPersonalArtists()
                if (filter == SearchFilter.SONG && localSongs.isNotEmpty() && isCurrentSearchRequest(_uiState.value, currentQuery, filter)) {
                    val instantPage = SearchResultPage(items = localSongs, continuation = null)
                    _uiState.update {
                        it.copy(
                            isSearching = false,
                            hasSearched = true,
                            selectedFilter = filter,
                            searchFailed = false,
                            unfilteredResults = instantPage,
                            filteredResults = instantPage.withoutBlockedItems(),
                        )
                    }
                } else {
                    _uiState.update { it.copy(isSearching = true, hasSearched = true, selectedFilter = filter, searchFailed = false) }
                }

                try {
                    val rawResult =
                        repository.searchFiltered(
                            currentQuery,
                            filter,
                            recordSearchHistory = recordSearchHistory,
                        )
                    val result =
                        SearchPersonalizer.personalizeFiltered(
                            page = rawResult,
                            query = currentQuery,
                            filter = filter,
                            localSongs = localSongs,
                            topArtists = topArtists,
                        )
                    if (!result.onlineSearchFailed) {
                        putCached(filteredCache, cacheKey, result, MAX_FILTERED_CACHE)
                        if (filter == SearchFilter.SONG) {
                            prefetchCompanionSummary(currentQuery, localSongs, topArtists)
                        }
                    }
                    if (isCurrentSearchRequest(_uiState.value, currentQuery, filter)) {
                        _uiState.update { state ->
                            state.copy(
                                unfilteredResults = result,
                                filteredResults = result.withoutBlockedItems(),
                                searchFailed = result.onlineSearchFailed,
                                isSearching = false,
                            )
                        }
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    if (isCurrentSearchRequest(_uiState.value, currentQuery, filter)) {
                        val emptyResult = SearchResultPage(emptyList(), null)
                        _uiState.update {
                            it.copy(
                                unfilteredResults = emptyResult,
                                filteredResults = emptyResult,
                                searchFailed = true,
                                isSearching = false,
                            )
                        }
                    }
                }
            }
    }

    fun retryLoadMoreFilteredResults() {
        _uiState.update { it.copy(loadMoreFailed = false) }
        loadMoreFilteredResults()
    }

    fun loadMoreFilteredResults() {
        val state = _uiState.value
        val query = state.query
        val filter = state.selectedFilter ?: return
        val continuation = state.filteredResults?.continuation ?: return
        val submitted = state.isQuerySubmitted
        if (!canLoadMoreFilteredResults(state, loadingContinuation)) return
        val recordSearchHistory = !Settings.shared.pauseSearchHistory
        val pendingHistoryMutation = historyMutationJob.takeIf { recordSearchHistory }

        loadingContinuation = continuation
        val generation = ++loadMoreGeneration
        loadMoreJob =
            scope.launch {
                pendingHistoryMutation?.join()
                _uiState.update { it.copy(isLoadingMore = true, loadMoreFailed = false) }
                try {
                    val nextPage =
                        repository.searchFiltered(
                            query,
                            filter,
                            continuation,
                            recordSearchHistory = recordSearchHistory,
                        )
                    val latest = _uiState.value
                    if (loadMoreGeneration != generation || !isCurrentSearchRequest(latest, query, filter, submitted) ||
                        latest.filteredResults?.continuation != continuation
                    ) {
                        return@launch
                    }
                    consumedContinuations += continuation
                    _uiState.update { current ->
                        if (!isCurrentSearchRequest(current, query, filter, submitted) ||
                            current.filteredResults?.continuation != continuation
                        ) {
                            current
                        } else {
                            val merged =
                                appendSearchResultPage(
                                    current.unfilteredResults ?: current.filteredResults,
                                    nextPage,
                                    continuation,
                                    consumedContinuations,
                                )
                            current.copy(
                                unfilteredResults = merged,
                                filteredResults = merged.withoutBlockedItems(),
                            )
                        }
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    if (loadMoreGeneration == generation) {
                        _uiState.update { current ->
                            if (isCurrentSearchRequest(current, query, filter, submitted)) {
                                current.copy(loadMoreFailed = true)
                            } else {
                                current
                            }
                        }
                    }
                } finally {
                    if (loadMoreGeneration == generation) {
                        loadingContinuation = null
                        _uiState.update { it.copy(isLoadingMore = false) }
                    }
                }
            }
    }

    private fun cancelLoadMore() {
        loadMoreJob?.cancel()
        loadMoreJob = null
        loadMoreGeneration++
        consumedContinuations.clear()
        loadingContinuation = null
        _uiState.update { it.copy(isLoadingMore = false, loadMoreFailed = false) }
    }

    fun clearFilter() {
        cancelLoadMore()
        _uiState.update { it.copy(selectedFilter = null, unfilteredResults = null, filteredResults = null) }
        if (_uiState.value.query.isNotEmpty()) {
            search(recordSearchHistory = !Settings.shared.pauseSearchHistory)
        }
    }

    fun addSearchHistory(query: String) {
        if (!shouldAddSearchHistory(query, Settings.shared.pauseSearchHistory)) return
        historySyncJob?.cancel()
        removedRemoteSearchQueries.remove(query.lowercase())
        searchHistoryRevisions[query] = ++nextSearchHistoryRevision
        persistSearchHistory((listOf(query) + localSearchHistory.filterNot { it.equals(query, ignoreCase = true) }).take(MAX_SEARCH_HISTORY))
        scope.launch { SearchPersonalizer.recordDbSearchHistory(query) }
        _uiState.update { state ->
            val currentHistory = state.searchHistory.filterNot { it.equals(query, ignoreCase = true) }.toMutableList()
            currentHistory.add(0, query)
            state.copy(searchHistory = currentHistory.take(MAX_SEARCH_HISTORY))
        }
    }

    fun searchFromHistory(query: String) = searchQuery(query)

    fun refreshSearchHistory() {
        resetRemoteHistoryIfSessionChanged()
        historySyncJob?.cancel()
        val session = repository.sessionSnapshot()
        val pendingMutation = historyMutationJob
        historySyncJob =
            scope.launch {
                pendingMutation?.join()
                val remoteHistory = repository.getSearchHistory() ?: return@launch
                if (repository.sessionSnapshot() != session) return@launch
                val visibleRemoteHistory = remoteHistory.filterNot { it.query.lowercase() in removedRemoteSearchQueries }
                removedRemoteSearchQueries.retainAll(remoteHistory.map { it.query.lowercase() }.toSet())
                _uiState.update { state ->
                    val syncedHistory =
                        (visibleRemoteHistory.map { it.query } + localSearchHistory)
                            .distinctBy(String::lowercase)
                            .take(MAX_SEARCH_HISTORY)
                    state.copy(
                        searchHistory = syncedHistory,
                        remoteSearchHistoryFeedbackTokens =
                            visibleRemoteHistory
                                .mapNotNull { entry ->
                                    entry.feedbackToken?.let { entry.query to it }
                                }.toMap(),
                    )
                }
            }
    }

    private fun resetRemoteHistoryIfSessionChanged() {
        val session = repository.sessionSnapshot()
        if (session.cookie == historySession.cookie && session.dataSyncId == historySession.dataSyncId &&
            session.authUser == historySession.authUser
        ) {
            return
        }
        historySession = session
        historySyncJob?.cancel()
        historyMutationJob?.cancel()
        removedRemoteSearchQueries.clear()
        _uiState.update {
            it.copy(
                searchHistory = localSearchHistory,
                remoteSearchHistoryFeedbackTokens = emptyMap(),
                searchHistoryClearGeneration = it.searchHistoryClearGeneration + 1,
                pendingSearchHistoryClears = 0,
            )
        }
    }

    fun removeSearchHistoryItem(query: String) {
        resetRemoteHistoryIfSessionChanged()
        historySyncJob?.cancel()
        val feedbackToken = _uiState.value.remoteSearchHistoryFeedbackTokens[query]
        if (feedbackToken == null && !repository.canManagePlaylists()) {
            removeLocalSearchHistory(setOf(query))
        } else {
            removeRemoteSearchHistory(mapOf(query to feedbackToken))
        }
    }

    fun clearSearchHistory() {
        if (!scope.isActive) return
        // Reset first so a pending clear from a previous account doesn't block this one.
        resetRemoteHistoryIfSessionChanged()
        // An overlapping clear would snapshot the already-hidden list, so a failed first clear could restore deleted entries.
        if (_uiState.value.isClearingSearchHistory) return
        historySyncJob?.cancel()
        val session = repository.sessionSnapshot()
        val state = _uiState.value

        fun isCurrentSession(): Boolean {
            val current = repository.sessionSnapshot()
            return current == session || current.isDelegationInstallationOf(session) || current.isVisitorPublicationOf(session)
        }
        val clearGeneration = state.searchHistoryClearGeneration
        val remoteTokens = state.remoteSearchHistoryFeedbackTokens.values.toList()
        val revisions =
            (state.searchHistory + localSearchHistory).distinct().associateWith { query ->
                searchHistoryRevisions.getOrPut(query) { ++nextSearchHistoryRevision }
            }
        val newlyRemovedQueries = revisions.keys.map(String::lowercase).toSet() - removedRemoteSearchQueries
        removedRemoteSearchQueries.addAll(newlyRemovedQueries)
        _uiState.update {
            it.copy(searchHistory = emptyList(), pendingSearchHistoryClears = it.pendingSearchHistoryClears + 1)
        }
        historyMutationJob =
            scope
                .launch {
                    historyMutationMutex.withLock {
                        try {
                            if (!isCurrentSession()) return@withLock
                            repository.clearSearchHistory(remoteTokens)
                            if (!isCurrentSession()) return@withLock
                            val unchangedQueries = revisions.filter { (query, revision) -> searchHistoryRevisions[query] == revision }.keys
                            removeLocalSearchHistory(unchangedQueries)
                            removedRemoteSearchQueries.addAll(unchangedQueries.map(String::lowercase))
                        } catch (e: CancellationException) {
                            throw e
                        } catch (_: Exception) {
                            if (!isCurrentSession()) return@withLock
                            val unchangedQueries = revisions.filter { (query, revision) -> searchHistoryRevisions[query] == revision }.keys
                            removedRemoteSearchQueries.removeAll(
                                newlyRemovedQueries.intersect(unchangedQueries.map(String::lowercase).toSet()),
                            )
                            _uiState.update { current ->
                                current.copy(
                                    searchHistory =
                                        (current.searchHistory + state.searchHistory.filter(unchangedQueries::contains))
                                            .distinctBy(String::lowercase)
                                            .take(10),
                                    historyMutationFailures = current.historyMutationFailures + 1,
                                )
                            }
                        }
                    }
                }.also { job ->
                    job.invokeOnCompletion {
                        _uiState.update { current ->
                            if (current.searchHistoryClearGeneration == clearGeneration) {
                                current.copy(pendingSearchHistoryClears = current.pendingSearchHistoryClears - 1)
                            } else {
                                current
                            }
                        }
                    }
                }
    }

    private fun removeLocalSearchHistory(queries: Set<String>) {
        if (queries.isEmpty()) return
        queries.forEach(searchHistoryRevisions::remove)
        scope.launch { queries.forEach { SearchPersonalizer.deleteDbSearchHistory(it) } }
        _uiState.update { state ->
            val updated = state.searchHistory.filterNot(queries::contains)
            persistSearchHistory(localSearchHistory.filterNot(queries::contains))
            state.copy(
                searchHistory = updated,
                remoteSearchHistoryFeedbackTokens = state.remoteSearchHistoryFeedbackTokens - queries,
            )
        }
    }

    private fun prefetchCompanionSongs(
        query: String,
        localSongs: List<SongItem>,
        topArtists: Set<String>,
    ) {
        val key = query.trim().lowercase() to SearchFilter.SONG
        if (filteredCache.containsKey(key)) return
        prefetchJob?.cancel()
        prefetchJob =
            scope.launch {
                val raw =
                    runCatching {
                        repository.searchFiltered(query, SearchFilter.SONG, recordSearchHistory = false)
                    }.getOrNull() ?: return@launch
                if (!raw.onlineSearchFailed) {
                    val personalized =
                        SearchPersonalizer.personalizeFiltered(
                            page = raw,
                            query = query,
                            filter = SearchFilter.SONG,
                            localSongs = localSongs,
                            topArtists = topArtists,
                        )
                    putCached(filteredCache, key, personalized, MAX_FILTERED_CACHE)
                }
            }
    }

    private fun prefetchCompanionSummary(
        query: String,
        localSongs: List<SongItem>,
        topArtists: Set<String>,
    ) {
        val key = query.trim().lowercase()
        if (summaryCache.containsKey(key)) return
        prefetchJob?.cancel()
        prefetchJob =
            scope.launch {
                val fromHistoryTitle = runCatching { getString(Res.string.search_from_your_history) }.getOrDefault("")
                val raw =
                    runCatching {
                        repository.getSearchSummary(query, recordSearchHistory = false)
                    }.getOrNull() ?: return@launch
                if (!raw.onlineSearchFailed) {
                    val personalized =
                        SearchPersonalizer.personalizeSummary(
                            summary = raw,
                            query = query,
                            localSongs = localSongs,
                            topArtists = topArtists,
                            fromHistoryTitle = fromHistoryTitle,
                        )
                    putCached(summaryCache, key, personalized, MAX_SUMMARY_CACHE)
                }
            }
    }

    private fun <K, V> putCached(
        cache: LinkedHashMap<K, V>,
        key: K,
        value: V,
        maxSize: Int,
    ) {
        cache.remove(key)
        cache[key] = value
        while (cache.size > maxSize) {
            val eldest = cache.entries.firstOrNull()?.key ?: break
            cache.remove(eldest)
        }
    }

    companion object {
        private const val MAX_SEARCH_HISTORY = 200
        private const val MAX_SUMMARY_CACHE = 30
        private const val MAX_FILTERED_CACHE = 40
        private const val MAX_SUGGESTIONS_CACHE = 50
    }

    private fun removeRemoteSearchHistory(items: Map<String, String?>) {
        val session = repository.sessionSnapshot()
        val versionedItems =
            items.mapValues { (query, feedbackToken) ->
                feedbackToken to searchHistoryRevisions.getOrPut(query) { ++nextSearchHistoryRevision }
            }
        historyMutationJob =
            scope.launch {
                historyMutationMutex.withLock {
                    try {
                        val remoteHistory =
                            if (items.values.any { it == null }) {
                                checkNotNull(repository.getSearchHistory(session)) { "Could not load search history" }
                            } else {
                                emptyList()
                            }
                        val currentItems = versionedItems.filter { (query, entry) -> searchHistoryRevisions[query] == entry.second }
                        val tokens =
                            currentItems.mapNotNull { (query, entry) ->
                                entry.first ?: remoteHistory.firstOrNull { it.query.equals(query, ignoreCase = true) }?.let {
                                    checkNotNull(it.feedbackToken) { "Search history entry has no removal token" }
                                }
                            }
                        repository.removeSearchHistoryItems(
                            tokens,
                            session,
                        )
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        _uiState.update { it.copy(historyMutationFailures = it.historyMutationFailures + 1) }
                        return@withLock
                    }
                    val unchangedQueries =
                        versionedItems
                            .filter { (query, tokenAndRevision) ->
                                searchHistoryRevisions[query] == tokenAndRevision.second
                            }.keys
                    removeLocalSearchHistory(unchangedQueries)
                    if (unchangedQueries.isNotEmpty()) {
                        removedRemoteSearchQueries.addAll(unchangedQueries.map(String::lowercase))
                        refreshSearchHistory()
                    }
                }
            }
    }

    fun removeRecentPlayedSearchSong(song: YTItem) {
        updateRecentPlayedSearchSongs(unfilteredRecentSearchItems.filterNot { it.id == song.id })
    }

    fun clearRecentPlayedSearchSongs() {
        updateRecentPlayedSearchSongs(emptyList())
    }

    fun addPlayedSearchSong(song: SongItem) {
        val updated = listOf(song) + unfilteredRecentSearchItems.filterNot { it.id == song.id }
        updateRecentPlayedSearchSongs(updated.take(12))
    }

    private fun updateRecentPlayedSearchSongs(items: List<YTItem>) {
        unfilteredRecentSearchItems = items
        saveRecentPlayedSearchSongs(items)
        _uiState.update { it.copy(recentSearchItems = BlockedContent.filterItems(items)) }
    }

    private fun loadRecentPlayedSearchSongs(): List<YTItem>? {
        val saved = Settings.shared.recentPlayedSearchSongsJson
        if (saved.isBlank()) return null
        return try {
            json.decodeFromString<PersistedSearchItems>(saved).items
        } catch (_: Exception) {
            null
        }
    }

    private fun saveRecentPlayedSearchSongs(items: List<YTItem>) {
        try {
            Settings.shared.recentPlayedSearchSongsJson =
                if (items.isEmpty()) {
                    ""
                } else {
                    json.encodeToString(PersistedSearchItems(items))
                }
        } catch (_: Exception) {
        }
    }

    private fun SearchSummaryPage.withoutBlockedSongs(): SearchSummaryPage =
        copy(
            summaries =
                summaries.mapNotNull { summary ->
                    val items = BlockedContent.filterItems(summary.items)
                    if (items.isEmpty()) null else summary.copy(items = items)
                },
        )

    private fun SearchResultPage.withoutBlockedItems(): SearchResultPage = copy(items = BlockedContent.filterItems(items))

    @Serializable
    private data class PersistedSearchItems(
        val items: List<YTItem>,
    )

    fun resetSearch() {
        suggestionsJob?.cancel()
        searchJob?.cancel()
        filterJob?.cancel()
        prefetchJob?.cancel()
        cancelLoadMore()
        _uiState.update {
            it.copy(
                query = "",
                isQuerySubmitted = false,
                hasSearched = false,
                searchFailed = false,
                searchSummary = null,
                unfilteredSearchSummary = null,
                filteredResults = null,
                unfilteredResults = null,
                selectedFilter = null,
                searchSuggestions = null,
                loadMoreFailed = false,
                isSearching = false,
            )
        }
    }

    private fun clearResults() {
        _uiState.update {
            it.copy(
                searchSummary = null,
                unfilteredSearchSummary = null,
                filteredResults = null,
                unfilteredResults = null,
                selectedFilter = null,
            )
        }
    }

    fun close() {
        sessionJob?.cancel()
        suggestionsJob?.cancel()
        searchJob?.cancel()
        filterJob?.cancel()
        prefetchJob?.cancel()
        loadMoreJob?.cancel()
        historySyncJob?.cancel()
        historyMutationJob?.cancel()
    }

    data class SearchUiState(
        val query: String = "",
        val isSearching: Boolean = false,
        val isQuerySubmitted: Boolean = false,
        val unfilteredSearchSummary: SearchSummaryPage? = null,
        val searchSummary: SearchSummaryPage? = null,
        val unfilteredResults: SearchResultPage? = null,
        val filteredResults: SearchResultPage? = null,
        val selectedFilter: SearchFilter? = null,
        val searchHistory: List<String> = emptyList(),
        internal val searchHistoryClearGeneration: Long = 0L,
        internal val pendingSearchHistoryClears: Int = 0,
        val historyMutationFailures: Int = 0,
        val remoteSearchHistoryFeedbackTokens: Map<String, String> = emptyMap(),
        val recentSearchItems: List<YTItem> = emptyList(),
        val hasSearched: Boolean = false,
        val searchSuggestions: SearchSuggestions? = null,
        val isLoadingMore: Boolean = false,
        val searchFailed: Boolean = false,
        val loadMoreFailed: Boolean = false,
    ) {
        val isClearingSearchHistory: Boolean get() = pendingSearchHistoryClears > 0
    }
}

object SearchHistoryCodec {
    private val json = Json

    fun isJson(value: String): Boolean = value.trimStart().startsWith("[")

    fun decode(value: String): List<String> {
        if (value.isBlank()) return emptyList()
        if (isJson(value)) {
            return try {
                json.decodeFromString<List<String>>(value).filter { it.isNotBlank() }
            } catch (_: Exception) {
                emptyList()
            }
        }
        val delimiter = if ('|' in value) '|' else ','
        return value.split(delimiter).map(String::trim).filter(String::isNotBlank)
    }

    fun encode(history: List<String>): String = json.encodeToString(history)
}

enum class SearchPresentation {
    IDLE,
    SUGGESTIONS,
    RESULTS,
}

fun searchPresentation(
    query: String,
    isSubmitted: Boolean,
): SearchPresentation =
    when {
        isSubmitted -> SearchPresentation.RESULTS
        query.isNotEmpty() -> SearchPresentation.SUGGESTIONS
        else -> SearchPresentation.IDLE
    }

fun isCurrentSearchRequest(
    state: SearchViewModel.SearchUiState,
    query: String,
    filter: SearchFilter? = state.selectedFilter,
    submitted: Boolean = state.isQuerySubmitted,
): Boolean =
    state.query == query &&
        state.selectedFilter == filter &&
        state.isQuerySubmitted == submitted

fun queryChangeState(
    state: SearchViewModel.SearchUiState,
    query: String,
): SearchViewModel.SearchUiState =
    state.copy(
        query = query,
        isQuerySubmitted = false,
        isSearching = false,
        searchSuggestions = state.searchSuggestions.takeIf { query.length >= 2 },
        searchFailed = false,
        loadMoreFailed = false,
    )

internal fun SearchViewModel.SearchUiState.clearUnavailableSearchFilter(
    hideVideoSongs: Boolean,
    hidePodcasts: Boolean,
): SearchViewModel.SearchUiState =
    if (
        selectedFilter != null &&
        selectedFilter !in
        SearchFilter.entries.toList().filterAvailableSearchFilters(hideVideoSongs, hidePodcasts)
    ) {
        copy(selectedFilter = null, unfilteredResults = null, filteredResults = null)
    } else {
        this
    }

internal fun appendSearchResultPage(
    current: SearchResultPage?,
    next: SearchResultPage,
    requestedContinuation: String,
    consumedContinuations: Set<String> = emptySet(),
): SearchResultPage {
    val items = (current?.items.orEmpty() + next.items).distinctBy(YTItem::id)
    return SearchResultPage(
        items = items,
        continuation = next.continuation?.takeUnless { it == requestedContinuation || it in consumedContinuations },
    )
}

internal fun canLoadMoreFilteredResults(
    state: SearchViewModel.SearchUiState,
    loadingContinuation: String?,
): Boolean =
    state.selectedFilter != null &&
        state.filteredResults?.continuation != null &&
        !state.isSearching &&
        !state.isLoadingMore &&
        !state.loadMoreFailed &&
        loadingContinuation == null

internal fun shouldAddSearchHistory(
    query: String,
    paused: Boolean,
): Boolean = !paused && !YouTubeUrlParser.isYouTubeUrl(query)
