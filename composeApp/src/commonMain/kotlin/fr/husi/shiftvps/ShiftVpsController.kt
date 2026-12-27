package fr.husi.shiftvps

import fr.husi.BuildConfig
import fr.husi.bg.BackendState
import fr.husi.bg.DefaultNetworkListener
import fr.husi.bg.ServiceState
import fr.husi.core.CoreClient
import fr.husi.database.DataStore
import fr.husi.database.GroupManager
import fr.husi.database.ProxyEntity
import fr.husi.database.ProxyGroup
import fr.husi.database.SagerDatabase
import fr.husi.database.SubscriptionBean
import fr.husi.database.preference.string
import fr.husi.database.preference.int
import fr.husi.fmt.http.HttpBean
import fr.husi.fmt.hysteria.HysteriaBean
import fr.husi.fmt.mieru.MieruBean
import fr.husi.fmt.naive.NaiveBean
import fr.husi.fmt.shadowsocks.ShadowsocksBean
import fr.husi.fmt.trojan.TrojanBean
import fr.husi.fmt.trusttunnel.TrustTunnelBean
import fr.husi.fmt.tuic.TuicBean
import fr.husi.fmt.v2ray.VLESSBean
import fr.husi.group.RawUpdater
import fr.husi.ktx.Logs
import fr.husi.platform.PlatformInfo
import fr.husi.repository.resolveRepository
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.Serializable
import org.koin.core.context.GlobalContext
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.security.MessageDigest
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.UUID
import javax.net.ssl.SSLException
import kotlin.time.TimeSource

class ShiftVpsController : AutoCloseable, ShiftVpsAccountActions {
    companion object {
        private const val FOREGROUND_REFRESH_GAP_MS = 30_000L
        private const val NETWORK_RESET_SETTLE_MS = 1_000L
        private val activeController = java.util.concurrent.atomic.AtomicReference<ShiftVpsController?>()

        /** Serializes a desktop installer with account verification and a queued connect action. */
        internal fun reserveApplicationUpdate(): AutoCloseable? =
            activeController.get()?.reserveUpdatePreparation()

        /** Recheck the same manual request after a potentially long macOS administrator dialog. */
        internal fun pendingDesktopConnectRequest(): DesktopConnectRequest? {
            val controller = activeController.get() ?: return null
            val generation = controller.sessionGeneration
            val profileId = controller.selectedProfileId ?: return null
            val requestId = controller.connectionRequestId ?: return null
            val sameRequest = {
                activeController.get() === controller && controller.sessionGeneration == generation &&
                    controller.connectionRequestId === requestId && controller.connectionPending &&
                    controller.selectedProfileId == profileId && controller.state.value.signedIn
            }
            val allowed = {
                controller.state.value.accessState == ShiftVpsAccessState.Active &&
                    controller.account?.let { runCatching { requireActiveAccount(it) }.isSuccess } == true
            }
            if (!sameRequest()) return null
            return DesktopConnectRequest(sameRequest, allowed) finish@{ reason ->
                val message = reason?.let { controller.repository.getString(desktopVpnSetupResource(it)) }
                if (!sameRequest()) return@finish
                controller.connectionPending = false
                if (reason != null && allowed()) {
                    controller.state.update { it.copy(error = message) }
                    controller.metric("connect_failed", errorCode = desktopVpnSetupMetric(reason))
                }
                controller.publishProfiles()
            }
        }
    }
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private val api = ShiftVpsApi()
    private val tokens = platformShiftVpsTokenStore()
    private val tokenAccess = Mutex()
    private val operation = Mutex()
    // A summary can revoke access while sync awaits it. Never join a job under this lock.
    private val sessionWrites = Mutex()
    private var surveyJob: Job? = null
    private var routeRefreshJob: Job? = null
    private var pendingRoute: RouteRefresh? = null
    private var preparationJob: Job? = null
    private val network = MutableStateFlow(ClientNetwork())
    private val retryFeed = MutableStateFlow(false)
    private val connectionPreparation = Mutex()
    private var loginJob: Job? = null
    private var activeVerificationUri: String? = null
    private var foregroundJob: Job? = null
    private var connectTimeoutJob: Job? = null
    private var summaryJob: Job? = null
    private var sessionGeneration = 0
    private var serverSelectionRevision = 0L
    private val recoveryBudget = RecoveryBudget()
    private var policy = ShiftVpsPolicy()
    private var account: ShiftVpsAccount? = null
    private var accountVerifiedAt = 0L
    private var sessionOwner: String? = null
    private var sessionDeviceId: Long? = null
    private var userSelectedServer = false
    private var selectedProfileId: Long? = null
    private var connectionPending = false
    private var connectionRequestId: Any? = null
    private class FirstResponseAttempt(val startedAt: TimeSource.Monotonic.ValueTimeMark)
    private var firstResponseAttempt: FirstResponseAttempt? = null
    private var firstResponseJob: Job? = null
    private var speedJob: Job? = null
    private var profiles = emptyList<ProxyEntity>()
    private var groups = emptyList<ShiftVpsServerGroup>()
    private val measurements = mutableMapOf<Long, ServerCandidate>()
    private val metrics = ClientMetricOutbox.decode("", System.currentTimeMillis())
    private var metricOwner: String? = null
    private val repository = resolveRepository()
    private val core: CoreClient = GlobalContext.get().get()
    private val cachedAccountIntents = DataStore.configurationStore.string("shiftvps.account_intents")

    val state: StateFlow<ShiftVpsUiState>
        field = MutableStateFlow(ShiftVpsUiState())

    private val eventQueue = Channel<ShiftVpsEvent>(Channel.BUFFERED)
    val events: Flow<ShiftVpsEvent> = eventQueue.receiveAsFlow()

    private val accountCoordinator by lazy {
        ShiftVpsAccountCoordinator(scope, api, state, ::accountIdentity, object : AccountIntentStore {
            override suspend fun load(): String = cachedAccountIntents.get()
            override suspend fun save(value: String) { cachedAccountIntents.set(value) }
        }, openUrl = { eventQueue.send(ShiftVpsEvent.OpenBrowser(it)) }, invalidIdentity = { owner, error ->
            scope.launch { if (owner.same(accountIdentity())) handleFailure(error) }
        }, signOut = { owner ->
            scope.launch { if (owner.same(accountIdentity())) logoutSession(notifyServer = false) }
        }, accessObserved = ::checkAccountAccess)
    }

    init {
        activeController.set(this)
        scope.launch {
            state.map { it.signedIn }.distinctUntilChanged().collectLatest { signedIn ->
                if (!signedIn) return@collectLatest
                val key = Any()
                try {
                    DefaultNetworkListener.watchConnectivity(key) { up ->
                        network.update { ClientNetwork(it.revision + 1, up) }
                    }
                    awaitCancellation()
                } finally {
                    withContext(NonCancellable) { DefaultNetworkListener.stop(key) }
                    network.value = ClientNetwork()
                }
            }
        }
        scope.launch {
            var previous = ClientNetwork()
            network.collect { link ->
                val changed = link.available == false || (previous.available != null && link.available != null)
                previous = link
                if (changed) {
                    surveyJob?.cancel()
                    clearFirstResponse()
                    measurements.clear()
                    publishProfiles()
                }
                state.update {
                    it.copy(networkUnavailable = link.available == false,
                        connectionHealth = if (changed && it.serviceState.connected)
                            ShiftVpsConnectionHealth.Checking else it.connectionHealth)
                }
            }
        }
        scope.launch {
            watchHandoverSurveys(network, state, needsSurvey = {
                policy.latency.probeOnLaunch && !connectionPending && !connectionPreparation.isLocked &&
                    surveyJob?.isActive != true && candidates().any { !it.checked }
            }, survey = ::surveySafely)
        }
        scope.launch {
            retryFeedWhenOnline(retryFeed, network) {
                if (retryFeed.value && state.value.signedIn && !state.value.refreshing && network.value.available != false) {
                    // A successful refresh clears retryFeed. Let it finish writing the cache.
                    scope.launch { syncAndProbe(false) }.join()
                }
            }
        }
        scope.launch {
            var previous = ServiceState.Idle
            BackendState.status.collect { status ->
                if (PlatformInfo.isAndroid && status.state.started && status.state != previous) {
                    managedServiceProfileId(status.state, DataStore.selectedProxy.get(), DataStore.currentProfile.get(),
                        profiles.map { it.id }.toSet())?.let { actual ->
                        if (selectedProfileId != actual) userSelectedServer = true
                        selectedProfileId = actual
                    }
                }
                state.update {
                    it.copy(serviceState = status.state, connectionHealth = when {
                        !status.state.connected -> ShiftVpsConnectionHealth.Unknown
                        !previous.connected -> ShiftVpsConnectionHealth.Checking
                        else -> it.connectionHealth
                    })
                }
                if (status.state.connected || status.state == ServiceState.Stopped) {
                    connectionPending = false
                    if (status.state == ServiceState.Stopped && previous != ServiceState.Idle) {
                        recordFirstResponseFailure("network_unreachable")
                    }
                }
                if (!status.state.started) cancelRouteRefresh()
                if (!status.state.connected && previous.connected) clearSpeedTest()
                if (status.state.connected && !previous.connected) checkFirstResponse()
                publishProfiles()
                when {
                    PlatformInfo.isAndroid -> Unit
                    status.state.connected && !previous.connected -> metric("connect_succeeded")
                    previous.connected && !status.state.connected -> metric("disconnected")
                }
                if (status.state == ServiceState.Connecting && previous != ServiceState.Connecting) {
                    connectTimeoutJob?.cancel()
                    connectTimeoutJob = scope.launch {
                        delay(policy.connectTimeoutMs.toLong())
                        if (BackendState.status.value.state == ServiceState.Connecting) {
                            metric("connect_failed", errorCode = "timeout")
                            repository.stopService()
                            state.update { it.copy(error = "Сервер не ответил. Выберите другой сервер и попробуйте ещё раз.") }
                        }
                    }
                } else if (status.state != ServiceState.Connecting) {
                    connectTimeoutJob?.cancel()
                }
                previous = status.state
            }
        }
        scope.launch {
            BackendState.alerts.collect {
                state.update { it.copy(error = "Не удалось установить соединение. Попробуйте другой сервер.") }
                if (PlatformInfo.isAndroid) recordFirstResponseFailure("configuration")
                else metric("connect_failed", errorCode = "configuration")
            }
        }
        scope.launch {
            while (isActive) {
                delay(policy.telemetry.batchIntervalSeconds * 1000L)
                flushMetrics()
            }
        }
        scope.launch {
            watchRecoveryNetwork(BackendState.status.map { it.state.connected }, network, ::recoverActiveConnection)
        }
    }

    private suspend fun recoverActiveConnection(link: ClientNetwork) {
        if (network.value != link || !BackendState.status.value.state.connected) return
        recoveryBudget.networkReady(link)
        val context = currentCoroutineContext()
        var initial = true
        var failures = 0
        while (context.isActive && network.value == link) {
            val initialCheck = initial
            initial = false
            if (!initialCheck) delay(nextHealthCheckMillis(failures))
            firstResponseJob?.join()
            // The first successful HTTP check already covers this startup interval.
            if (initialCheck && state.value.connectionHealth == ShiftVpsConnectionHealth.Verified) continue
            val profileId = selectedProfileId ?: continue
            val groupId = state.value.selectedId ?: continue
            val generation = sessionGeneration
            val revision = serverSelectionRevision
            fun current() = context.isActive && network.value == link &&
                generation == sessionGeneration && revision == serverSelectionRevision &&
                selectedProfileId == profileId && state.value.selectedId == groupId &&
                state.value.signedIn && state.value.accessState == ShiftVpsAccessState.Active &&
                state.value.serviceState == ServiceState.Connected && BackendState.status.value.state.connected &&
                !connectionPending && state.value.preparingServerId == null
            if (!current() || connectionPreparation.isLocked || routeRefreshJob?.isActive == true || surveyJob?.isActive == true) continue
            val snapshot = candidates()
            val cluster = serverClusters(snapshot, groups).firstOrNull { it.id == groupId } ?: continue
            if (profileId !in cluster.profileIds) continue
            val latency = policy.latency
            try {
                if (DataStore.currentProfile.get() != profileId) continue
                var failure = ServerProbeFailure.Unknown
                suspend fun checkPath() = assessActivePath(latency.testUrl) { url ->
                    if (!current()) ServerProbeResult.Inconclusive(ServerProbeFailure.Setup)
                    else probeActiveServer(core, latency, url, cluster.gaming).also {
                        if (it is ServerProbeResult.Inconclusive) failure = it.reason
                    }
                }
                fun received() = BackendState.status.value.speed?.rxTotal
                val before = received()
                val health = confirmActivePath(::checkPath, ::received)
                if (!current()) continue
                failures = if (health == ShiftVpsConnectionHealth.Unreachable) (failures + 1).coerceAtMost(4) else 0
                if (health == ShiftVpsConnectionHealth.Verified) recoveryBudget.renew()
                if (health == ShiftVpsConnectionHealth.Unreachable &&
                    state.value.connectionHealth == ShiftVpsConnectionHealth.Verified
                ) metric("app_error", errorCode = failure.metricCode)
                state.update { it.copy(connectionHealth = health) }
                if (health != ShiftVpsConnectionHealth.Unreachable || !recoveryBudget.canAttempt(revision)) continue
                val replacement = findRecoveryRoute(cluster, snapshot, profileId, latency) { candidate, target ->
                    val profile = profiles.firstOrNull { it.id == candidate.profileId }
                    if (!current() || before != received() || profile == null ||
                        candidate.endpointId != diagnosticServerId(profile) || !isManagedProfileCompatible(profile)) {
                        ServerProbeResult.Inconclusive(ServerProbeFailure.Setup)
                    } else probeManagedProfile(core, profile, target)
                }
                if (!current() || surveyJob?.isActive == true || !connectionPreparation.tryLock()) continue
                try {
                    val token = verifiedConnectionToken()
                    if (DataStore.currentProfile.get() != profileId || DataStore.selectedProxy.get() != profileId ||
                        !current() || before != received() || snapshot != candidates() ||
                        cluster !in serverClusters(snapshot, groups)) continue
                    if (replacement == null) {
                        // A physical network change can stall every standalone test. Keep the TUN up.
                        if (!recoveryBudget.reserve(revision, reload = false)) continue
                        core.resetNetwork()
                        delay(NETWORK_RESET_SETTLE_MS)
                        val afterReset = checkPath()
                        if (current()) {
                            if (afterReset == ShiftVpsConnectionHealth.Verified) recoveryBudget.renew()
                            state.update { it.copy(connectionHealth = afterReset) }
                        }
                    } else {
                        val selected = profiles.firstOrNull { it.id == replacement } ?: continue
                        if (!isManagedProfileCompatible(selected)) continue
                        reloadManagedRoute(groupId, selected, token, {
                            current() && cluster.matchesCheckedRoute(replacement, snapshot, candidates(), groups)
                        }) {
                            recoveryBudget.reserve(revision, reload = true)
                        }
                    }
                } finally {
                    connectionPreparation.unlock()
                }
            } catch (error: Exception) {
                if (error is CancellationException && !currentCoroutineContext().isActive) throw error
                if (current() && error is ClientApiException && (error.status == 401 ||
                        error.code == "subscription_expired" || error.code == "device_deleted")) {
                    handleFailure(error)
                }
            }
        }
    }

    fun onForeground() {
        if (foregroundJob?.isActive == true) {
            if (state.value.signedIn && state.value.authCode == null) {
                accountCoordinator.refresh()
                val sinceRefresh = state.value.lastUpdatedMillis?.let { System.currentTimeMillis() - it }
                if (sinceRefresh == null || sinceRefresh !in 0L..FOREGROUND_REFRESH_GAP_MS) {
                    scope.launch { syncAndProbe(policy.latency.probeOnLaunch) }
                }
            }
            return
        }
        foregroundJob = scope.launch {
            state.update { it.copy(loading = true) }
            try {
                val generation = sessionGeneration
                val token = currentToken()
                if (!token.isNullOrBlank()) {
                    val saved = ShiftVpsAccessCache.load(token)
                    val storedProfiles = if (saved != null) managedProfiles() else emptyList()
                    val rememberedProfile = if (state.value.serviceState.connected) DataStore.currentProfile.get()
                        else DataStore.selectedProxy.get()
                    if (generation != sessionGeneration) return@launch
                    sessionOwner = tokenOwner(token)
                    sessionDeviceId = saved?.deviceId
                    policy = saved?.policy ?: ShiftVpsPolicy()
                    account = saved?.account
                    accountVerifiedAt = saved?.verifiedAt ?: 0L
                    profiles = storedProfiles
                    groups = saved?.groups.orEmpty()
                    selectedProfileId = rememberedProfile.takeIf { id -> profiles.any { it.id == id } }
                    userSelectedServer = selectedProfileId != null
                    state.update { it.copy(signedIn = true, accountName = account?.name.orEmpty(), loading = false,
                        policyVersion = policy.version, lastUpdatedMillis = saved?.feedUpdatedAt,
                        accessState = cachedAccessState(account, accountVerifiedAt)) }
                    publishProfiles()
                    if (state.value.serviceState.connected) checkFirstResponse()
                    accountCoordinator.refresh()
                    syncAndProbe(policy.latency.probeOnLaunch)
                }
            } catch (error: Exception) {
                handleFailure(error)
            } finally {
                state.update { it.copy(loading = false) }
            }
            while (isActive) {
                delay(policy.refreshIntervalSeconds * 1000L)
                if (state.value.signedIn) syncAndProbe(false)
            }
        }
    }

    fun signIn() {
        if (state.value.signedIn || loginJob?.isActive == true) return
        loginJob = scope.launch {
            state.update { it.copy(loading = true, error = null) }
            val generation = sessionGeneration
            var stage = LoginStage.AUTHORIZE
            try {
                val verifier = createVerifier()
                val grant = api.authorize(platform(), platformName(), verifierChallenge(verifier))
                activeVerificationUri = grant.verificationUri
                state.update { it.copy(authCode = grant.userCode, loading = false) }
                eventQueue.send(ShiftVpsEvent.OpenBrowser(grant.verificationUri))
                val deadline = System.currentTimeMillis() + grant.expiresIn * 1000L
                var interval = grant.interval
                while (System.currentTimeMillis() < deadline) {
                    delay(interval * 1000L)
                    try {
                        stage = LoginStage.POLL
                        val issued = api.identityToken(grant.grantId, verifier)
                        val token = issued.token
                        tokenAccess.withLock {
                            if (sessionGeneration != generation) return@launch
                            stage = LoginStage.STORE
                            forgetCachedProfiles()
                            DataStore.configurationStore.edit { ShiftVpsAccessCache.clear(it) }
                            tokens.save(token)
                            if (sessionGeneration != generation) return@launch
                            metricOwner = tokenOwner(token)
                            sessionOwner = tokenOwner(token)
                            sessionDeviceId = null
                        }
                        state.update { it.copy(authCode = null, signedIn = true, loading = true,
                            accessState = accessState(issued.accessActive)) }
                        accountCoordinator.refresh()
                        syncAndProbe(true)
                        return@launch
                    } catch (error: ClientApiException) {
                        when (error.code) {
                            "authorization_pending" -> Unit
                            "slow_down" -> interval = (interval + 2).coerceAtMost(30)
                            else -> throw error
                        }
                    }
                }
                state.update { it.copy(error = "Время входа истекло. Нажмите «Войти» ещё раз.") }
            } catch (error: Exception) {
                if (error is CancellationException) throw error
                val diagnostic = loginFailureDiagnostic(stage, error)
                Logs.w("ShiftVPS login failed: $diagnostic")
                handleFailure(error)
                state.update { it.copy(error = "${it.error.orEmpty()}\nКод: $diagnostic") }
            } finally {
                activeVerificationUri = null
                state.update { it.copy(loading = false, authCode = null) }
            }
        }
    }

    fun cancelLogin() { loginJob?.cancel() }
    fun reopenLogin() {
        val url = activeVerificationUri ?: return
        if (state.value.authCode != null && loginJob?.isActive == true) openPage(url)
    }
    fun dismissError() { state.update { it.copy(error = null) } }

    fun refresh() { scope.launch { syncAndProbe(true) } }
    fun refreshSummary() {
        if (!state.value.signedIn || summaryJob?.isActive == true) return
        summaryJob = scope.launch {
            val generation = sessionGeneration
            val token = summaryToken()
            if (generation != sessionGeneration) return@launch
            if (token == null) {
                state.update { it.copy(summaryError = "Не удалось загрузить данные аккаунта.") }
                return@launch
            }
            state.update { it.copy(summaryLoading = true, summaryError = null) }
            try {
                val summary = api.accountSummary(token)
                if (!state.value.signedIn || summaryToken() != token || generation != sessionGeneration) return@launch
                checkAccountAccess(summary.device.id, summary.account.accessActive)
                state.update { it.copy(summary = summary, accountName = summary.account.name,
                    accessState = accessState(summary.account.accessActive)) }
            } catch (error: Exception) {
                if (error is CancellationException) throw error
                if (!state.value.signedIn || summaryToken() != token) return@launch
                if (generation == sessionGeneration && error is ClientApiException &&
                    (error.status == 401 || error.code == "subscription_expired" || error.code == "device_deleted")) {
                    handleFailure(error)
                } else {
                    state.update { it.copy(summaryError = "Не удалось загрузить данные аккаунта.") }
                }
            } finally {
                if (generation == sessionGeneration || state.value.signedIn && summaryToken() == token) {
                    state.update { it.copy(summaryLoading = false) }
                }
            }
        }
    }

    private fun checkAccountAccess(deviceId: Long, active: Boolean) {
        requireSameDevice(sessionDeviceId, deviceId)
        if (!active && (account != null || profiles.isNotEmpty() || connectionPending || state.value.serviceState.started)) {
            throw ClientApiException("subscription_expired", 403)
        }
        sessionDeviceId = deviceId
    }

    fun openAccount() { openPage(ACCOUNT_PAGE) }
    fun openPayment() { openPage(PAYMENT_PAGE) }
    fun openReferral() { openPage(REFERRAL_PAGE) }
    private fun openPage(url: String) { scope.launch { eventQueue.send(ShiftVpsEvent.OpenBrowser(url)) } }

    private suspend fun summaryToken(): String? = try {
        currentToken()
    } catch (error: Exception) {
        if (error is CancellationException) throw error
        null
    }

    private suspend fun accountIdentity(): AccountIdentity? {
        val generation = sessionGeneration
        val token = summaryToken() ?: return null
        return if (generation == sessionGeneration) AccountIdentity(token, generation) else null
    }

    override fun refreshAccountDetails() { accountCoordinator.refreshAccountDetails(); refreshSummary() }
    override fun addDevice(name: String) { accountCoordinator.addDevice(name) }
    override fun renameDevice(deviceId: Long, name: String) { accountCoordinator.renameDevice(deviceId, name) }
    override fun deleteDevice(deviceId: Long) { accountCoordinator.deleteDevice(deviceId) }
    override fun changePassword(currentPassword: String, newPassword: String, confirmPassword: String) {
        accountCoordinator.changePassword(currentPassword, newPassword, confirmPassword)
    }
    override fun unlinkTelegram() { accountCoordinator.unlinkTelegram() }
    override fun createCheckout(planCode: String, paymentMethod: String) { accountCoordinator.createCheckout(planCode, paymentMethod) }
    override fun requestLegacyPayout(network: String, wallet: String) { accountCoordinator.requestLegacyPayout(network, wallet) }
    override fun reconcileAccountOperation(requestId: String) { accountCoordinator.reconcileAccountOperation(requestId) }
    override fun openAccountLink(link: ShiftVpsAccountLink) { accountCoordinator.openAccountLink(link) }
    override fun dismissAccountAction() { accountCoordinator.dismissAccountAction() }

    fun checkServers() {
        if (state.value.accessState != ShiftVpsAccessState.Active) return
        scope.launch { surveySafely() }
    }

    fun testSpeed() {
        val current = state.value
        if (!current.signedIn || !current.serviceState.connected || current.speedChecking) return
        val profile = profiles.firstOrNull { it.id == selectedProfileId } ?: return
        state.update { it.copy(speedChecking = true, downloadKbps = null, speedFailed = false) }
        speedJob = scope.launch {
            val measured = try {
                if (DataStore.currentProfile.get() == profile.id) measureDownloadKbps(core) else null
            } catch (error: Exception) {
                if (error is CancellationException) throw error
                null
            }
            if (state.value.serviceState.connected && selectedProfileId == profile.id &&
                DataStore.currentProfile.get() == profile.id
            ) {
                state.update { it.copy(speedChecking = false, downloadKbps = measured, speedFailed = measured == null) }
                if (measured != null) metric("speed_sample", profile, downloadKbps = measured)
            } else {
                state.update { it.copy(speedChecking = false) }
            }
        }
    }

    private fun clearSpeedTest() {
        speedJob?.cancel()
        speedJob = null
        state.update { it.copy(speedChecking = false, downloadKbps = null, speedFailed = false) }
    }

    private fun checkFirstResponse() {
        val link = network.value
        if (link.available == false) {
            clearFirstResponse()
            return
        }
        val attempt = firstResponseAttempt
        val profile = profiles.firstOrNull { it.id == selectedProfileId }
        if (profile == null) {
            recordFirstResponseFailure("configuration")
            state.update { it.copy(connectionHealth = ShiftVpsConnectionHealth.Unknown) }
            return
        }
        firstResponseJob?.cancel()
        val revision = serverSelectionRevision
        val generation = sessionGeneration
        state.update { it.copy(connectionHealth = ShiftVpsConnectionHealth.Checking) }
        firstResponseJob = scope.launch {
            if (DataStore.currentProfile.get() != profile.id) {
                firstResponseAttempt = null
                state.update { it.copy(connectionHealth = ShiftVpsConnectionHealth.Unknown) }
                if (attempt != null) metric("connection_quality", profile, errorCode = "configuration")
                return@launch
            }
            val latency = policy.latency
            var failure = ServerProbeFailure.Unknown
            val before = BackendState.status.value.speed?.rxTotal
            val resultHealth = assessActivePath(latency.testUrl) { url ->
                val result = probeActiveServer(core, latency, url, profile.requireBean().isGamingProfile())
                if (result is ServerProbeResult.Inconclusive) failure = result.reason
                result
            }
            val health = firstResponseHealth(resultHealth, before, BackendState.status.value.speed?.rxTotal)
            if (link != network.value && link.available != null) return@launch
            if (revision != serverSelectionRevision || generation != sessionGeneration ||
                !state.value.serviceState.connected ||
                selectedProfileId != profile.id || DataStore.currentProfile.get() != profile.id
            ) return@launch
            state.update { it.copy(connectionHealth = health) }
            if (health == ShiftVpsConnectionHealth.Verified) recoveryBudget.renew()
            if (attempt == null || firstResponseAttempt !== attempt) return@launch
            firstResponseAttempt = null
            if (health == ShiftVpsConnectionHealth.Verified) metric("connection_quality", profile,
                latency = attempt.startedAt.elapsedNow().inWholeMilliseconds.coerceIn(0, 60_000).toInt())
            else metric("connection_quality", profile, errorCode = failure.metricCode)
        }
    }

    private fun recordFirstResponseFailure(code: String) {
        if (firstResponseAttempt == null) return
        clearFirstResponse()
        metric("connection_quality", errorCode = code)
    }

    private fun clearFirstResponse() {
        firstResponseAttempt = null
        firstResponseJob?.cancel()
        firstResponseJob = null
    }

    fun selectServer(id: Long) {
        if (state.value.accessState != ShiftVpsAccessState.Active) return
        if (state.value.serviceState == ServiceState.Stopping ||
            (connectionPending && !state.value.serviceState.started)) return
        val candidates = candidates()
        val row = serverClusters(candidates, groups).firstOrNull { it.id == id } ?: return
        val profileId = chooseProfile(row, candidates) ?: return
        if (state.value.selectedId == id) return
        val revision = ++serverSelectionRevision
        cancelRouteRefresh()
        surveyJob?.cancel()
        state.update { it.copy(preparingServerId = null) }
        clearFirstResponse()
        if (!state.value.serviceState.canStop) {
            userSelectedServer = true
            selectedProfileId = profileId
            state.update { it.copy(selectedId = id) }
            scope.launch {
                operation.withLock {
                    if (revision == serverSelectionRevision) DataStore.selectedProxy.set(profileId)
                }
            }
            return
        }
        val generation = sessionGeneration
        state.update { it.copy(preparingServerId = id, error = null) }
        preparationJob = scope.launch {
            connectionPreparation.withLock {
                var attemptedProfile: ProxyEntity? = null
                fun current() = generation == sessionGeneration && revision == serverSelectionRevision &&
                    state.value.signedIn && state.value.accessState == ShiftVpsAccessState.Active &&
                    state.value.serviceState.canStop
                try {
                    if (!current()) return@withLock
                    val token = verifiedConnectionToken()
                    if (!current()) return@withLock
                    applyManagedPolicy(policy)
                    val resolved = prepareConnectionProfile(row, candidates, ::current) { attemptedProfile = it }
                        ?: throw ClientApiException("no_server")
                    val selected = profiles.firstOrNull { it.id == resolved } ?: throw ClientApiException("no_server")
                    attemptedProfile = selected
                    if (!isManagedProfileCompatible(selected)) throw ClientApiException("unsupported_transport")
                    val switched = reloadManagedRoute(id, selected, token, {
                        current() && row.matchesCheckedRoute(resolved, candidates, this@ShiftVpsController.candidates(), groups)
                    })
                    if (switched) userSelectedServer = true
                    else if (current()) throw ClientApiException("no_server")
                } catch (error: Exception) {
                    if (error is CancellationException) throw error
                    if (generation != sessionGeneration || revision != serverSelectionRevision) return@withLock
                    handleFailure(error)
                    // A failed switch leaves the old route active. It did not cause this failure.
                    metric("connect_failed", profile = attemptedProfile, errorCode = diagnosticCode(error))
                } finally {
                    if (revision == serverSelectionRevision) state.update { it.copy(preparingServerId = null) }
                }
            }
        }
    }

    private suspend fun reloadManagedRoute(
        groupId: Long, selected: ProxyEntity, token: String, current: () -> Boolean,
        reserve: () -> Boolean = { true },
    ): Boolean = sessionWrites.withLock {
        if (!current() || profiles.none { it.id == selected.id && diagnosticServerId(it) == diagnosticServerId(selected) }) {
            return@withLock false
        }
        val version = DataStore.configurationStore.int("shiftvps.active_policy_version")
        val previousId = DataStore.selectedProxy.get()
        val previousRouting = managedAndroidRoutingSnapshot.get()
        val previousVersion = version.get()
        if (!current()) return@withLock false
        commitRouteChange(
            persist = {
                storeManagedAndroidRouting(selected, policy)
                version.set(policy.version)
                DataStore.selectedProxy.set(selected.id)
            },
            rollback = {
                if (DataStore.selectedProxy.get() == selected.id) DataStore.selectedProxy.set(previousId)
                managedAndroidRoutingSnapshot.set(previousRouting)
                version.set(previousVersion)
            },
            current = current,
            reserve = reserve,
        ) {
            prepareServiceMetrics(tokenOwner(token), policy.version)
            clearFirstResponse()
            clearSpeedTest()
            selectedProfileId = selected.id
            connectionRequestId = Any()
            state.update { it.copy(selectedId = groupId, error = null, policyVersion = policy.version,
                connectionHealth = ShiftVpsConnectionHealth.Unknown) }
            repository.reloadServiceIfRunning()
        }
    }

    private suspend fun verifiedConnectionToken(): String {
        val generation = sessionGeneration
        val token = currentToken() ?: throw ClientApiException("invalid_token", 401)
        if (generation != sessionGeneration || !state.value.signedIn) throw CancellationException()
        if (tokenOwner(token) != sessionOwner) throw ClientApiException("invalid_token", 401)
        val cached = account
        if (cached != null) requireActiveAccount(cached)
        if (cached == null || !recentVerification(accountVerifiedAt)) {
            val manifest = api.manifest(token, policy)
            requireActiveAccount(manifest.account)
            sessionWrites.withLock {
                if (generation != sessionGeneration || !state.value.signedIn) throw CancellationException()
                saveVerifiedAccess(token, manifest, feedUpdated = false)
            }
        }
        if (generation != sessionGeneration || !state.value.signedIn) throw CancellationException()
        return token
    }

    // Called with sessionWrites held. Never advance the feed timestamp on a manifest-only check.
    private suspend fun saveVerifiedAccess(token: String, manifest: ShiftVpsManifest, feedUpdated: Boolean) {
        val owner = tokenOwner(token)
        if (sessionOwner != owner) throw ClientApiException("invalid_token", 401)
        requireSameDevice(sessionDeviceId, manifest.deviceId)
        val generation = sessionGeneration
        val verifiedAt = System.currentTimeMillis()
        DataStore.configurationStore.edit {
            ShiftVpsAccessCache.save(it, owner, manifest, verifiedAt, feedUpdated)
        }
        if (generation != sessionGeneration || sessionOwner != owner) throw CancellationException()
        account = manifest.account
        accountVerifiedAt = verifiedAt
        sessionDeviceId = manifest.deviceId ?: sessionDeviceId
        policy = manifest.policy.validated()
    }

    fun toggleConnection() {
        if (state.value.preparingServerId != null) {
            serverSelectionRevision++
            preparationJob?.cancel()
            connectionPending = false
            connectionRequestId = null
            clearFirstResponse()
            state.update { it.copy(preparingServerId = null) }
            return
        }
        if (state.value.serviceState.canStop) {
            serverSelectionRevision++
            cancelRouteRefresh()
            connectionRequestId = null
            clearFirstResponse()
            clearSpeedTest()
            repository.stopService()
            return
        }
        if (connectionPending) return
        if (state.value.accessState != ShiftVpsAccessState.Active) {
            state.update { it.copy(error = if (it.accessState == ShiftVpsAccessState.Inactive)
                "Подписка не активна. Выберите тариф в аккаунте." else "Сначала обновите данные аккаунта.") }
            return
        }
        val groupId = state.value.selectedId ?: return
        val generation = sessionGeneration
        val revision = ++serverSelectionRevision
        userSelectedServer = true
        surveyJob?.cancel()
        state.update { it.copy(preparingServerId = groupId, error = null) }
        preparationJob = scope.launch {
            // The cancelled attempt may still be unwinding. Do not lose the next tap.
            connectionPreparation.lock()
            val attempt = FirstResponseAttempt(TimeSource.Monotonic.markNow())
            if (policy.telemetry.enabled) firstResponseAttempt = attempt
            fun current() = generation == sessionGeneration && revision == serverSelectionRevision &&
                state.value.signedIn && state.value.accessState == ShiftVpsAccessState.Active &&
                !state.value.serviceState.started
            try {
                if (!current()) return@launch
                val token = verifiedConnectionToken()
                if (!current()) return@launch
                val candidates = candidates()
                val row = serverClusters(candidates, groups).firstOrNull { it.id == groupId }
                    ?: throw ClientApiException("no_server")
                applyManagedPolicy(policy)
                val selected = prepareConnectionProfile(row, candidates, ::current) ?: throw ClientApiException("no_server")
                sessionWrites.withLock {
                    if (!current()) return@launch
                    if (!row.matchesCheckedRoute(selected, candidates, this@ShiftVpsController.candidates(), groups)) {
                        throw ClientApiException("no_server")
                    }
                    val selectedProfile = profiles.firstOrNull { it.id == selected } ?: throw ClientApiException("no_server")
                    if (!isManagedProfileCompatible(selectedProfile)) throw ClientApiException("unsupported_transport")
                    storeManagedAndroidRouting(selectedProfile, policy)
                    if (!current()) return@launch
                    selectedProfileId = selected
                    connectionPending = true
                    connectionRequestId = Any()
                    DataStore.selectedProxy.set(selected)
                    DataStore.configurationStore.int("shiftvps.active_policy_version").set(policy.version)
                }
                if (!current()) {
                    connectionPending = false
                    return@launch
                }
                state.update { it.copy(error = null, policyVersion = policy.version) }
                prepareServiceMetrics(tokenOwner(token), policy.version)
                if (!current()) {
                    connectionPending = false
                    return@launch
                }
                eventQueue.send(ShiftVpsEvent.LaunchVpn)
            } catch (error: Exception) {
                if (generation != sessionGeneration || revision != serverSelectionRevision) return@launch
                connectionPending = false
                connectionRequestId = null
                if (error is CancellationException) throw error
                handleFailure(error)
                metric("connect_failed", errorCode = diagnosticCode(error))
            } finally {
                if (revision == serverSelectionRevision) state.update { it.copy(preparingServerId = null) }
                if (!connectionPending && firstResponseAttempt === attempt) clearFirstResponse()
                connectionPreparation.unlock()
            }
        }
    }

    fun permissionDenied() {
        connectionPending = false
        state.update { it.copy(error = "Разрешите VPN-подключение в системном окне, чтобы подключиться.") }
        metric("connect_failed", errorCode = "permission")
    }

    fun logout() { logoutSession(notifyServer = true) }

    private fun forgetCachedProfiles() {
        sessionOwner = null
        sessionDeviceId = null
        policy = ShiftVpsPolicy()
        account = null
        accountVerifiedAt = 0L
        profiles = emptyList()
        groups = emptyList()
        measurements.clear()
        selectedProfileId = null
        userSelectedServer = false
    }

    private fun logoutSession(notifyServer: Boolean) {
        retryFeed.value = false
        preparationJob?.cancel()
        surveyJob?.cancel()
        cancelRouteRefresh()
        serverSelectionRevision++
        sessionGeneration++
        clearFirstResponse()
        clearSpeedTest()
        summaryJob?.cancel()
        accountCoordinator.reset()
        metricOwner = null
        metrics.clear()
        prepareServiceMetrics(null, policy.version)
        // Disk cleanup can fail. The next sign-in must never inherit these in-memory profiles.
        forgetCachedProfiles()
        loginJob?.cancel()
        connectionPending = false
        while (eventQueue.tryReceive().isSuccess) { /* Discard actions from the previous session. */ }
        state.update { ShiftVpsUiState(loading = true, networkUnavailable = it.networkUnavailable) }
        repository.stopService()
        scope.launch {
            try {
                val token = tokenAccess.withLock {
                    val previous = runCatching { tokens.load() }.getOrNull()
                    tokens.clear()
                    previous
                }
                operation.withLock {
                    sessionWrites.withLock {
                        DataStore.configurationStore.edit { ShiftVpsAccessCache.clear(it) }
                        clearManagedProfiles()
                        managedAndroidRoutingSnapshot.set("")
                    }
                    metrics.clear()
                    state.update { ShiftVpsUiState(networkUnavailable = it.networkUnavailable) }
                }
                if (notifyServer && token != null) runCatching { api.logout(token) }
            } catch (error: Exception) {
                handleFailure(error)
                state.update { it.copy(loading = false) }
            }
        }
    }

    private suspend fun syncAndProbe(probe: Boolean) {
        if (!state.value.signedIn) return
        if (network.value.available == false) {
            state.update { it.copy(serverRefreshFailed = true) }
            retryFeed.value = true
            return
        }
        if (!operation.tryLock()) return
        var shouldProbe = false
        var reconcile: RouteRefresh? = null
        val generation = sessionGeneration
        state.update { it.copy(refreshing = true) }
        try {
            refreshSummary()
            if (state.value.accessState == ShiftVpsAccessState.Inactive) summaryJob?.join()
            val token = currentToken() ?: return
            if (generation != sessionGeneration) return
            if (tokenOwner(token) != sessionOwner) throw ClientApiException("invalid_token", 401)
            if (state.value.accessState == ShiftVpsAccessState.Inactive) {
                if (profiles.isNotEmpty() || state.value.serviceState.started || connectionPending) {
                    handleFailure(ClientApiException("subscription_expired", 403))
                    accountCoordinator.refresh()
                }
                return
            }
            val manifest = api.manifest(token, policy)
            requireActiveAccount(manifest.account)
            if (generation != sessionGeneration) return
            requireSameDevice(sessionDeviceId, manifest.deviceId)
            state.update { if (it.accessState == ShiftVpsAccessState.Unknown)
                it.copy(accessState = ShiftVpsAccessState.Active, accountName = manifest.account.name)
            else it }
            val feed = try {
                api.feed(token)
            } catch (error: Exception) {
                // A failed download does not invalidate a positive check for this exact device.
                if (transientFeedFailure(error) && manifest.deviceId != null && profiles.isNotEmpty()) {
                    sessionWrites.withLock {
                        if (generation != sessionGeneration || !state.value.signedIn) return
                        saveVerifiedAccess(token, manifest, feedUpdated = false)
                    }
                }
                throw error
            }
            val parsed = withContext(Dispatchers.Default) { RawUpdater.parseRaw(feed) }
                ?.takeIf { it.isNotEmpty() } ?: throw ClientApiException("invalid_feed")
            val compatible = prepareManagedFeed(parsed, manifest.serverGroups)
            if (generation != sessionGeneration) return
            val previousSelectedProfile: Long?
            val previousGroup: Long?
            val oldEndpoints: Map<Long, String>
            sessionWrites.withLock {
                if (generation != sessionGeneration || !state.value.signedIn) return
                val group = managedGroup()
                oldEndpoints = profiles.associate { it.id to diagnosticServerId(it) }
                val update = RawUpdater.tidyProxies(compatible, SubscriptionBean(), group, false, mutableListOf())
                val updatedProfiles = SagerDatabase.proxyDao.getByGroup(group.id).first().filter { isManagedProfileCompatible(it) }
                if (generation != sessionGeneration) return
                previousSelectedProfile = selectedProfileId
                previousGroup = state.value.selectedId
                saveVerifiedAccess(token, manifest, feedUpdated = true)
                profiles = updatedProfiles
                groups = manifest.serverGroups
                shouldProbe = probe || update.diff.changed > 0
            }
            if (generation != sessionGeneration || !state.value.signedIn) return
            state.update {
                it.copy(accountName = manifest.account.name, policyVersion = policy.version,
                    lastUpdatedMillis = System.currentTimeMillis(), serverRefreshFailed = false, loading = false)
            }
            publishProfiles()
            retryFeed.value = false
            if (previousSelectedProfile != null && state.value.serviceState.started) {
                reconcile = pendingRoute?.takeIf {
                    it.stillSelected(previousSelectedProfile, generation, serverSelectionRevision)
                } ?: if (endpointChanged(previousSelectedProfile, oldEndpoints, candidates())) {
                    RouteRefresh(previousSelectedProfile, previousGroup, generation, serverSelectionRevision)
                } else null
            }
            metric("feed_updated")
        } catch (error: Exception) {
            if (error is CancellationException) throw error
            if (generation != sessionGeneration) return
            if (error is ClientApiException && (error.status == 401 ||
                    error.code in setOf("subscription_expired", "device_deleted", "unsupported_transport"))
            ) {
                retryFeed.value = false
                handleFailure(error)
            } else {
                state.update { it.copy(serverRefreshFailed = true) }
                retryFeed.value = transientFeedFailure(error)
            }
            metric("feed_update_failed", errorCode = diagnosticCode(error))
        } finally {
            state.update { it.copy(refreshing = false) }
            operation.unlock()
        }
        reconcile?.let { replacement ->
            surveyJob?.cancel()
            routeRefreshJob?.cancel()
            pendingRoute = replacement
            routeRefreshJob = scope.launch {
                try {
                    reconcileChangedRoute(replacement)
                    if (isActive && pendingRoute === replacement) pendingRoute = null
                } catch (error: Exception) {
                    if (error is CancellationException) throw error
                    if (generation == sessionGeneration && isActive) {
                        if (transientFeedFailure(error)) retryFeed.value = true
                        handleFailure(error)
                    }
                }
            }
        }
        if (generation == sessionGeneration && shouldProbe) surveySafely()
    }

    private fun cancelRouteRefresh() {
        pendingRoute = null
        routeRefreshJob?.cancel()
    }

    private suspend fun reconcileChangedRoute(rotation: RouteRefresh) {
        val (oldId, oldGroup) = rotation
        // Wait outside the feed lock. A manual change must be able to finish first.
        if (state.value.serviceState == ServiceState.Connecting) {
            withTimeoutOrNull(policy.connectTimeoutMs.toLong()) {
                state.first { it.serviceState != ServiceState.Connecting }
            } ?: return
        }
        val context = currentCoroutineContext()
        fun current() = context.isActive && rotation.stillSelected(selectedProfileId, sessionGeneration, serverSelectionRevision) &&
            state.value.signedIn && state.value.accessState == ShiftVpsAccessState.Active &&
            state.value.serviceState.connected && state.value.preparingServerId == null
        fun unavailable() {
            state.update { it.copy(error = "Сервер больше недоступен. Выберите другой сервер.") }
            repository.stopService()
        }
        if (!current() || DataStore.currentProfile.get() != oldId || !current()) return
        // A removed location cannot authorize a move to a different country, even while offline.
        if (serverClusters(candidates(), groups).none { it.id == oldGroup }) return unavailable()
        reconcileOnStableLink(network) { link ->
            connectionPreparation.withLock {
                fun valid() = current() && link == network.value
                if (!valid() || DataStore.currentProfile.get() != oldId || !valid()) return@withLock false
                val token = verifiedConnectionToken()
                if (!valid()) return@withLock false
                val snapshot = candidates()
                val cluster = serverClusters(snapshot, groups).firstOrNull { it.id == oldGroup }
                if (cluster == null) {
                    unavailable()
                    return@withLock true
                }
                val next = findRecoveryRoute(cluster, snapshot, null, policy.latency) { candidate, target ->
                    val profile = profiles.firstOrNull { it.id == candidate.profileId }
                    if (!valid() || profile == null || candidate.endpointId != diagnosticServerId(profile) ||
                        !isManagedProfileCompatible(profile)) ServerProbeResult.Inconclusive(ServerProbeFailure.Setup)
                    else probeManagedProfile(core, profile, target)
                }
                if (!valid()) return@withLock false
                val profile = profiles.firstOrNull { it.id == next }
                if (profile != null && isManagedProfileCompatible(profile)) {
                    account?.let { requireActiveAccount(it) }
                    return@withLock reloadManagedRoute(cluster.id, profile, token, {
                        valid() && cluster.matchesCheckedRoute(profile.id, snapshot, candidates(), groups)
                    })
                }
                if (valid()) unavailable()
                false
            }
        }
    }

    private suspend fun surveySafely() = coroutineScope {
        if (state.value.accessState != ShiftVpsAccessState.Active || pendingRoute != null || connectionPreparation.isLocked ||
            surveyJob?.isActive == true) return@coroutineScope
        surveyJob = launch {
            try { probeProfiles() }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (error: Exception) { handleFailure(error) }
        }
    }

    private suspend fun prepareConnectionProfile(
        cluster: ServerCluster, snapshot: List<ServerCandidate>, current: () -> Boolean,
        onProbe: (ProxyEntity) -> Unit = {},
    ): Long? {
        if (!current()) throw CancellationException()
        return chooseConnectionProfile(cluster, snapshot) { candidate ->
            if (!current()) throw CancellationException()
            val profile = profiles.firstOrNull { it.id == candidate.profileId } ?: throw CancellationException()
            if (diagnosticServerId(profile) != candidate.endpointId || profile.requireBean().isGamingProfile() != candidate.gaming) {
                throw ClientApiException("no_server")
            }
            onProbe(profile)
            val result = probeSelectableProfile(core, profile, policy.latency)
            if (!current()) throw CancellationException()
            measurements[profile.id] = candidate.copy(latencyMs = (result as? ServerProbeResult.Success)?.latencyMs,
                checked = true, checking = false, probeFailure = (result as? ServerProbeResult.Inconclusive)?.reason)
            publishProfiles()
            result
        }
    }

    private suspend fun probeProfiles() = coroutineScope {
        if (state.value.accessState != ShiftVpsAccessState.Active) return@coroutineScope
        val link = network.value
        if (profiles.isEmpty() || link.available == false) return@coroutineScope
        applyManagedPolicy(policy)
        profiles.forEach { profile ->
            measurements[profile.id] = candidate(profile).copy(checking = true)
        }
        state.update { it.copy(probing = true) }
        publishProfiles()
        val gate = Semaphore(policy.latency.concurrency)
        try {
            // A successful TCP handshake is not evidence that the gaming route can carry datagrams.
            profiles.groupBy { diagnosticServerId(it) to it.requireBean().isGamingProfile() }.map { (key, members) ->
                launch {
                    gate.withPermit {
                        val (endpoint, gaming) = key
                        val profile = members.firstOrNull { it.id == selectedProfileId } ?: members.first()
                        val result = if (state.value.serviceState.connected && profile.id == selectedProfileId &&
                            DataStore.currentProfile.get() == profile.id
                        ) {
                            val policyLatency = policy.latency
                            probeActivePath(policyLatency.testUrl) { url -> probeActiveServer(core, policyLatency, url, gaming) }
                        } else probeSelectableProfile(core, profile, policy.latency)
                        if (link.available != null && link != network.value) return@withPermit
                        val latency = (result as? ServerProbeResult.Success)?.latencyMs
                        val failure = (result as? ServerProbeResult.Inconclusive)?.reason
                        if (failure != null) Logs.w("ShiftVPS server probe inconclusive: ${failure.name}")
                        for (member in members) {
                            val current = profiles.firstOrNull { it.id == member.id } ?: continue
                            if (diagnosticServerId(current) != endpoint || current.requireBean().isGamingProfile() != gaming) continue
                            measurements[current.id] = candidate(current).copy(
                                latencyMs = latency, checking = false, checked = true, probeFailure = failure,
                            )
                        }
                        publishProfiles()
                    }
                }
            }.joinAll()
            if (link.available != null && link != network.value) return@coroutineScope
            // One bounded batch per survey; failure rows are most useful when a large list is probed.
            candidates().filterNot { it.gaming }.sortedBy { if (it.checked && it.latencyMs == null) 0 else 1 }.take(20).forEach { candidate ->
                profiles.firstOrNull { it.id == candidate.profileId }?.let { profile ->
                    metric("latency_sample", profile, candidate.latencyMs, candidate.probeFailure?.metricCode)
                }
            }
            if (!userSelectedServer && !state.value.serviceState.started && !connectionPending && !connectionPreparation.isLocked) {
                state.value.servers.firstOrNull { !it.gaming && it.reachable == true }?.let { best ->
                    state.update { it.copy(selectedId = best.id) }
                    publishProfiles()
                }
            }
        } finally {
            measurements.replaceAll { _, candidate -> candidate.copy(checking = false) }
            state.update { it.copy(probing = false) }
            publishProfiles()
        }
    }

    private fun publishProfiles() {
        val candidates = candidates()
        val clusters = serverClusters(candidates, groups)
        val pinned = selectedProfileId.takeIf { state.value.serviceState.started || connectionPending }
        val rows = clusters.map { cluster -> clusterRow(cluster, candidates, pinned) }
        state.update { current ->
            val servers = orderServerRows(rows, current.servers, current.probing)
            val selected = pinned?.let { profileId -> clusters.firstOrNull { profileId in it.profileIds }?.id }
                ?: current.selectedId?.takeIf { id -> servers.any { it.id == id } }
                ?: selectedProfileId?.let { profileId -> clusters.firstOrNull { profileId in it.profileIds }?.id }
                ?: servers.firstOrNull { !it.gaming }?.id
            if (pinned == null) {
                selectedProfileId = clusters.firstOrNull { it.id == selected }?.let { chooseProfile(it, candidates) }
            }
            current.copy(servers = servers, selectedId = selected,
                surveyNetworkFailure = surveySuggestsNetworkChange(candidates, clusters.size))
        }
    }

    private fun candidate(profile: ProxyEntity): ServerCandidate {
        val endpoint = diagnosticServerId(profile)
        val gaming = profile.requireBean().isGamingProfile()
        return measurements[profile.id]?.takeIf { it.endpointId == endpoint && it.gaming == gaming }
            ?.copy(name = profile.displayName())
            ?: ServerCandidate(profile.id, endpoint, profile.displayName(), gaming = gaming)
    }

    private fun candidates(): List<ServerCandidate> = profiles.map(::candidate)

    private suspend fun currentToken(): String? {
        val generation = sessionGeneration
        return tokenAccess.withLock {
            tokens.load().also { token ->
                if (generation == sessionGeneration) metricOwner = token?.let(::tokenOwner)
            }
        }
    }

    private suspend fun managedGroup(): ProxyGroup = SagerDatabase.groupDao.allGroups().first()
        .firstOrNull { it.name == SHIFT_VPS_MANAGED_GROUP }
        ?: GroupManager.createGroup(ProxyGroup(name = SHIFT_VPS_MANAGED_GROUP))

    private suspend fun managedProfiles(): List<ProxyEntity> {
        val group = SagerDatabase.groupDao.allGroups().first().firstOrNull { it.name == SHIFT_VPS_MANAGED_GROUP } ?: return emptyList()
        return SagerDatabase.proxyDao.getByGroup(group.id).first().filter { isManagedProfileCompatible(it) }
    }

    private suspend fun clearManagedProfiles() {
        SagerDatabase.groupDao.allGroups().first().filter { it.name == SHIFT_VPS_MANAGED_GROUP }.forEach { GroupManager.deleteGroup(it.id) }
        DataStore.selectedProxy.set(0L)
    }

    private suspend fun handleFailure(error: Exception) {
        if (error is CancellationException) throw error
        if (error is ClientApiException && (error.status == 401 || error.code in setOf("subscription_expired", "device_deleted"))) {
            sessionGeneration++
            retryFeed.value = false
            clearFirstResponse()
            clearSpeedTest()
            val caller = currentCoroutineContext()[Job]
            summaryJob?.takeUnless { it === caller }?.cancel()
            surveyJob?.takeUnless { it === caller }?.cancel()
            routeRefreshJob?.takeUnless { it === caller }?.cancel()
            pendingRoute = null
            accountCoordinator.reset()
            connectionPending = false
            connectionRequestId = null
            val revokedGeneration = sessionGeneration
            state.update { it.copy(accessState = ShiftVpsAccessState.Inactive, preparingServerId = null) }
            withContext(NonCancellable) {
                // A revocation may be detected by the recovery job itself. Stopping the
                // service cancels that job and must not interrupt credential invalidation.
                repository.stopService()
                if (error.status == 401) tokenAccess.withLock {
                    if (revokedGeneration == sessionGeneration) tokens.clear()
                }
                sessionWrites.withLock {
                    if (revokedGeneration != sessionGeneration) return@withLock
                    DataStore.configurationStore.edit { ShiftVpsAccessCache.clear(it) }
                    clearManagedProfiles()
                    managedAndroidRoutingSnapshot.set("")
                }
            }
            if (revokedGeneration != sessionGeneration) return
            profiles = emptyList()
            groups = emptyList()
            measurements.clear()
            selectedProfileId = null
            connectionPending = false
            metrics.clear()
            metricOwner = null
            prepareServiceMetrics(null, policy.version)
            while (eventQueue.tryReceive().isSuccess) { /* Revoked sessions cannot launch queued actions. */ }
            account = null
            accountVerifiedAt = 0L
            if (error.status == 401) {
                sessionOwner = null
                sessionDeviceId = null
                policy = ShiftVpsPolicy()
            }
            state.update { it.copy(servers = emptyList(), selectedId = null, signedIn = error.status != 401,
                summary = if (error.status == 401 || error.code == "device_deleted") null else it.summary,
                summaryLoading = false, accessState = if (error.status == 401) ShiftVpsAccessState.Unknown else ShiftVpsAccessState.Inactive,
                serverRefreshFailed = false, surveyNetworkFailure = false, lastUpdatedMillis = null,
                accountDetails = if (error.status == 401 || error.code == "device_deleted") null else it.accountDetails,
                accountDetailsLoading = false, accountAction = ShiftVpsAccountActionState()) }
        }
        val message = if (error is ClientApiException && error.code == "unsupported_transport") {
            "В подписке нет совместимых подключений. Обновите приложение или обратитесь в поддержку."
        } else if (error is ClientApiException && error.code == "device_limit") {
            "Достигнут лимит устройств. Удалите старое устройство в личном кабинете и повторите вход."
        } else when (diagnosticCode(error)) {
            "subscription_expired" -> "Подписка закончилась. Продлите её в личном кабинете."
            "authentication" -> "Войдите в аккаунт ещё раз."
            "timeout" -> "Сервер не ответил вовремя. Попробуйте ещё раз."
            "tls" -> "Не удалось проверить защищённое соединение. Попробуйте другую сеть."
            else -> "Не удалось обновить данные. Проверьте интернет и попробуйте ещё раз."
        }
        state.update { it.copy(error = message) }
    }

    private fun metric(
        event: String, profile: ProxyEntity? = profiles.firstOrNull { it.id == selectedProfileId },
        latency: Int? = null, errorCode: String? = null, downloadKbps: Int? = null,
    ) {
        if (event == "connect_failed") recordFirstResponseFailure(errorCode ?: "unknown")
        if (!policy.telemetry.enabled || !state.value.signedIn) return
        val owner = metricOwner ?: return
        val now = System.currentTimeMillis()
        metrics.append(owner, ClientMetric(event, profile?.let(::diagnosticServerId), latency?.coerceIn(0, 60000), errorCode,
            BuildConfig.VERSION_NAME.substringBefore('-').take(32), platform(), policy.version,
            occurredAt = now / 1000L, downloadKbps = downloadKbps), now)
    }

    private suspend fun flushMetrics() {
        if (network.value.available == false) return
        if (!policy.telemetry.enabled) { metrics.clear(); return }
        val token = currentToken() ?: return
        val owner = tokenOwner(token)
        val batch = metrics.peek(owner, System.currentTimeMillis())
        if (batch.isEmpty()) return
        try {
            api.metrics(token, batch.map { it.metric }, metricBatchId(owner, batch))
            metrics.acknowledge(owner, batch.map { it.id }.toSet())
        } catch (error: Exception) {
            if (error is CancellationException) throw error
            if (error is ClientApiException && (error.status == 401 || error.code == "subscription_expired")) {
                if (currentToken() == token) handleFailure(error)
            }
        }
    }

    private fun reserveUpdatePreparation(): AutoCloseable? {
        if (!connectionPreparation.tryLock()) return null
        if (connectionPending || state.value.preparingServerId != null || !canRestartApplication(BackendState.status.value.state)) {
            connectionPreparation.unlock()
            return null
        }
        return AutoCloseable { connectionPreparation.unlock() }
    }

    override fun close() {
        activeController.compareAndSet(this, null)
        scope.cancel()
    }

}

internal fun recentVerification(verifiedAt: Long, now: Long = System.currentTimeMillis()): Boolean =
    verifiedAt > 0L && now - verifiedAt in 0L..86_400_000L

internal fun cachedAccessState(account: ShiftVpsAccount?, verifiedAt: Long, now: Long = System.currentTimeMillis()): ShiftVpsAccessState =
    if (account != null && recentVerification(verifiedAt, now) &&
        runCatching { requireActiveAccount(account, Instant.ofEpochMilli(now)) }.isSuccess
    ) ShiftVpsAccessState.Active else ShiftVpsAccessState.Unknown

internal fun requireActiveAccount(account: ShiftVpsAccount, now: Instant = Instant.now()) {
    if (!account.accessActive) throw ClientApiException("subscription_expired", 403)
    val expires = account.subscriptionExpiresAt ?: return
    val instant = runCatching { Instant.parse(expires) }.getOrElse {
        runCatching { LocalDateTime.parse(expires.replace(' ', 'T')).toInstant(ZoneOffset.UTC) }
            .getOrElse { throw ClientApiException("invalid_account") }
    }
    if (!instant.isAfter(now)) throw ClientApiException("subscription_expired", 403)
}

private fun platform(): String = when {
    PlatformInfo.isAndroid -> "android"
    PlatformInfo.isMacOs -> "macos"
    else -> "windows"
}

private fun platformName(): String = when (platform()) {
    "android" -> "ShiftVPS Android"
    "macos" -> "ShiftVPS Mac"
    else -> "ShiftVPS Windows"
}

internal enum class LoginStage { AUTHORIZE, POLL, STORE }

internal fun loginFailureDiagnostic(stage: LoginStage, error: Exception): String {
    val status = (error as? ClientApiException)?.status?.takeIf { it in 100..599 } ?: 0
    val storage = if (stage == LoginStage.STORE) when (error.javaClass.simpleName) {
        "KeyStoreException" -> "KEYSTORE"
        "KeyPermanentlyInvalidatedException" -> "KEY_INVALID"
        "UnrecoverableKeyException" -> "KEY_READ"
        "UserNotAuthenticatedException" -> "KEY_AUTH"
        "ProviderException" -> "PROVIDER"
        "FileNotFoundException" -> "FILE"
        "IOException" -> "IO"
        "SecurityException" -> "PERMISSION"
        else -> null
    } else null
    val reason = storage ?: when (diagnosticCode(error)) {
        "timeout" -> "TIMEOUT"
        "dns" -> "DNS"
        "tls" -> "TLS"
        "subscription_expired" -> "ACCESS"
        "authentication" -> "AUTH"
        "configuration" -> "API"
        else -> "NET"
    }
    return "L-${stage.name.first()}-$reason-$status"
}

private fun diagnosticCode(error: Exception): String = when (error) {
    is SocketTimeoutException -> "timeout"
    is UnknownHostException -> "dns"
    is SSLException -> "tls"
    is ClientApiException -> when {
        error.code == "subscription_expired" -> "subscription_expired"
        error.status == 401 -> "authentication"
        else -> "configuration"
    }
    else -> "network_unreachable"
}

internal fun diagnosticServerId(profile: ProxyEntity): String {
    val bean = profile.requireBean()
    val protocol = when (bean) {
        is VLESSBean -> "vless"
        is TrojanBean -> "trojan"
        is NaiveBean -> "naive"
        is ShadowsocksBean -> "ss"
        is MieruBean -> "mieru"
        is TrustTunnelBean -> "trusttunnel"
        is TuicBean -> "tuic"
        is HysteriaBean -> if (bean.protocolVersion == HysteriaBean.PROTOCOL_VERSION_2) "hysteria2" else "hysteria"
        is HttpBean -> if (bean.isTLS) "https" else "http"
        else -> "unknown"
    }
    val identity = "$protocol|${bean.serverAddress.lowercase()}|${bean.serverPort}"
    return MessageDigest.getInstance("SHA-256").digest(identity.toByteArray(Charsets.UTF_8))
        .joinToString("") { "%02x".format(it.toInt() and 255) }
}

internal class AccountIdentity(val token: String, val generation: Int) {
    fun same(other: AccountIdentity?): Boolean = other != null && token == other.token && generation == other.generation
    override fun toString(): String = "AccountIdentity"
}

internal interface AccountIntentStore {
    suspend fun load(): String
    suspend fun save(value: String)
}

@Serializable
internal data class SavedAccountIntent(val accountId: Long, val kind: String, val requestId: String, val fingerprint: String)

/** Account effects are isolated from the VPN repository and can be tested without launching a client. */
internal class ShiftVpsAccountCoordinator(
    private val scope: CoroutineScope,
    private val api: ShiftVpsApi,
    private val state: MutableStateFlow<ShiftVpsUiState>,
    private val identity: suspend () -> AccountIdentity?,
    private val intents: AccountIntentStore,
    private val openUrl: suspend (String) -> Unit,
    private val invalidIdentity: (AccountIdentity, ClientApiException) -> Unit,
    private val signOut: (AccountIdentity) -> Unit,
    private val accessObserved: (Long, Boolean) -> Unit = { _, _ -> },
) : ShiftVpsAccountActions {
    private val mutation = Mutex()
    private var refreshJob: Job? = null
    private var mutationJob: Job? = null
    private var detailsIdentity: AccountIdentity? = null
    private var revision = 0L
    private val retryAllowed = mutableSetOf<String>()

    override fun refreshAccountDetails() { refresh() }

    internal fun refresh(): Job {
        if (state.value.accountAction.busy) return scope.launch { }
        refreshJob?.cancel()
        val requestRevision = ++revision
        return scope.launch {
            val owner = identity() ?: return@launch
            if (!owner.same(detailsIdentity)) state.update { it.copy(accountDetails = null) }
            state.update { it.copy(accountDetailsLoading = true, accountDetailsError = null) }
            try {
                val details = api.accountDetails(owner.token)
                if (!current(owner) || requestRevision != revision) return@launch
                accessObserved(details.currentDeviceId, details.account.accessActive)
                detailsIdentity = owner
                state.update { it.copy(accountDetails = details, accountName = details.account.name,
                    accessState = accessState(details.account.accessActive), accountDetailsError = null) }
                try {
                    val saved = savedIntents().firstOrNull { it.accountId == details.accountId }
                    if (!current(owner) || requestRevision != revision) return@launch
                    if (saved != null && state.value.accountAction.kind == null) state.update {
                        it.copy(accountAction = ShiftVpsAccountActionState(actionKind(saved.kind),
                            ShiftVpsAccountActionPhase.Uncertain, errorCode = "operation_unknown", requestId = saved.requestId))
                    }
                } catch (error: Exception) {
                    if (error is CancellationException) throw error
                    if (!current(owner) || requestRevision != revision) return@launch
                    state.update { it.copy(accountAction = ShiftVpsAccountActionState(
                        phase = ShiftVpsAccountActionPhase.Error, errorCode = "operation_state_unavailable")) }
                }
            } catch (error: Exception) {
                if (error is CancellationException) throw error
                if (!current(owner) || requestRevision != revision) return@launch
                if (error is ClientApiException && (error.status == 401 || error.code == "subscription_expired" ||
                        error.code == "device_deleted")) invalidIdentity(owner, error)
                else state.update { it.copy(accountDetailsError = "account_details_unavailable") }
            } finally {
                if (current(owner) && requestRevision == revision) state.update { it.copy(accountDetailsLoading = false) }
            }
        }.also { refreshJob = it }
    }

    override fun addDevice(name: String) {
        val normalized = runCatching { validDeviceName(name) }.getOrElse { inputError(); return }
        mutate(ShiftVpsAccountActionKind.AddDevice, durableKind = "device_add", payload = normalized,
            validate = { if (!it.capabilities.addDevice) throw ClientApiException("subscription_expired", 403) }) { token, requestId ->
            MutationResult(operation = api.addDevice(token, normalized, requestId!!).operation)
        }
    }

    override fun renameDevice(deviceId: Long, name: String) {
        val normalized = runCatching { validDeviceName(name) }.getOrElse { inputError(); return }
        mutate(ShiftVpsAccountActionKind.RenameDevice, deviceId,
            validate = { require(it.devices.any { row -> row.id == deviceId }) }) { token, _ ->
            api.renameDevice(token, deviceId, normalized)
            MutationResult()
        }
    }

    override fun deleteDevice(deviceId: Long) {
        mutate(ShiftVpsAccountActionKind.DeleteDevice, deviceId,
            validate = { require(it.devices.any { row -> row.id == deviceId }) }) { token, _ ->
            val current = details().currentDeviceId
            val response = api.deleteDevice(token, deviceId)
            require(response.currentDeviceDeleted == (current == deviceId))
            MutationResult(signOut = response.logoutRequired)
        }
    }

    override fun changePassword(currentPassword: String, newPassword: String, confirmPassword: String) {
        if (currentPassword.codePointCount(0, currentPassword.length) !in 1..256 ||
            newPassword.codePointCount(0, newPassword.length) !in 12..256 || newPassword != confirmPassword) {
            inputError(); return
        }
        mutate(ShiftVpsAccountActionKind.ChangePassword,
            validate = { require(it.capabilities.changePassword) }) { token, _ ->
            api.changePassword(token, currentPassword, newPassword, confirmPassword)
            MutationResult(signOut = true)
        }
    }

    override fun unlinkTelegram() {
        mutate(ShiftVpsAccountActionKind.UnlinkTelegram,
            validate = { require(it.capabilities.unlinkTelegram) }) { token, _ ->
            api.unlinkTelegram(token)
            MutationResult()
        }
    }

    override fun createCheckout(planCode: String, paymentMethod: String) {
        mutate(ShiftVpsAccountActionKind.Checkout, durableKind = "checkout", payload = "$planCode|$paymentMethod", validate = { account ->
            require(account.capabilities.checkout && account.billing.onlineAvailable)
            require(account.plans.any { it.code == planCode } && paymentMethod in account.billing.paymentMethods)
        }) { token, requestId ->
            MutationResult(operation = api.createCheckout(token, planCode, paymentMethod, requestId!!).operation)
        }
    }

    override fun requestLegacyPayout(network: String, wallet: String) {
        if (network !in setOf("TRC20", "ERC20") || !wallet.matches(Regex("[A-Za-z0-9]{20,80}"))) {
            inputError(); return
        }
        mutate(ShiftVpsAccountActionKind.LegacyPayout, durableKind = "payout", payload = "$network|$wallet",
            validate = { require(it.legacyReferral.canRequestPayout && !it.legacyReferral.hasPendingPayout) }) { token, requestId ->
            MutationResult(operation = api.requestLegacyPayout(token, network, wallet, requestId!!).operation)
        }
    }

    override fun reconcileAccountOperation(requestId: String) {
        if (runCatching { requireRequestId(requestId) }.isFailure) { inputError(); return }
        mutate(ShiftVpsAccountActionKind.Reconcile, suppliedRequestId = requestId) { token, _ ->
            MutationResult(operation = api.accountOperation(token, requestId).operation)
        }
    }

    private data class MutationResult(val operation: ShiftVpsOperation? = null, val signOut: Boolean = false)

    private fun mutate(kind: ShiftVpsAccountActionKind, deviceId: Long? = null, durableKind: String? = null,
        payload: String = "", suppliedRequestId: String? = null,
        validate: (ShiftVpsFullAccount) -> Unit = {},
        perform: suspend (String, String?) -> MutationResult) {
        if (mutationJob?.isActive == true) return
        if (state.value.accountAction.phase == ShiftVpsAccountActionPhase.Uncertain && kind != ShiftVpsAccountActionKind.Reconcile) return
        mutationJob = scope.launch {
            if (!mutation.tryLock()) return@launch
            var owner: AccountIdentity? = null
            var requestId = suppliedRequestId
            var sent = false
            try {
                owner = identity() ?: throw ClientApiException("invalid_token", 401)
                if (!owner.same(detailsIdentity) || !state.value.signedIn) throw ClientApiException("account_details_unavailable")
                ++revision; refreshJob?.cancel()
                state.update { it.copy(accountDetailsLoading = false, accountAction = ShiftVpsAccountActionState(
                    kind, ShiftVpsAccountActionPhase.Running, deviceId, requestId = requestId)) }
                validate(details())
                if (durableKind != null) {
                    val account = details()
                    val saved = savedIntents()
                    val previous = saved.firstOrNull { it.accountId == account.accountId && it.kind == durableKind }
                    val serverPending = account.pendingOperations.firstOrNull { it.kind == durableKind && !terminal(it) }
                    val fingerprint = fingerprint("$durableKind|$payload")
                    if (previous != null) {
                        requestId = previous.requestId
                        if (requestId !in retryAllowed || previous.fingerprint != fingerprint) throw ClientApiException("operation_pending")
                        retryAllowed.remove(requestId)
                    } else if (serverPending != null) {
                        requestId = serverPending.requestId
                        throw ClientApiException("operation_pending")
                    } else {
                        requestId = UUID.randomUUID().toString()
                        require(saved.size < 30)
                        saveIntents(saved + SavedAccountIntent(account.accountId, durableKind, requestId, fingerprint))
                    }
                }
                if (!current(owner)) return@launch
                state.update { it.copy(accountAction = it.accountAction.copy(requestId = requestId)) }
                sent = true
                val result = perform(owner.token, requestId)
                if (!current(owner)) return@launch
                if (result.signOut) {
                    state.update { it.copy(accountAction = it.accountAction.copy(phase = ShiftVpsAccountActionPhase.Success)) }
                    signOut(owner)
                    return@launch
                }
                val operation = result.operation
                if (operation != null) {
                    require(operation.requestId == requestId)
                    applyOperation(operation)
                    if (terminal(operation)) removeIntent(operation.requestId)
                    val uncertain = !terminal(operation) && (operation.state in setOf("pending", "unknown") ||
                        operation.kind == "checkout" && operation.checkoutStatus == "unknown")
                    val resultKind = if (operation.kind == "checkout" && !terminal(operation)) ShiftVpsAccountActionKind.Checkout else kind
                    state.update { it.copy(accountAction = ShiftVpsAccountActionState(resultKind,
                        if (uncertain) ShiftVpsAccountActionPhase.Uncertain else if (operation.state == "failed" &&
                            !(operation.kind == "checkout" && terminal(operation))) ShiftVpsAccountActionPhase.Error else ShiftVpsAccountActionPhase.Success,
                        deviceId, if (uncertain) "operation_${operation.state}" else operation.error, operation.requestId)) }
                    if (!uncertain && operation.kind == "checkout" && operation.checkoutStatus == "created" &&
                        !details().account.isFree && details().capabilities.checkout) {
                        operation.checkoutUrl?.let { if (current(owner)) openUrl(it) }
                    }
                } else state.update { it.copy(accountAction = it.accountAction.copy(phase = ShiftVpsAccountActionPhase.Success)) }
                refresh()
            } catch (error: Exception) {
                if (error is CancellationException) throw error
                if (owner != null && !current(owner)) return@launch
                if (error is ClientApiException && error.status == 401 && owner != null) {
                    invalidIdentity(owner, error)
                } else {
                    val notFound = kind == ShiftVpsAccountActionKind.Reconcile && error is ClientApiException && error.code == "operation_not_found"
                    if (notFound && requestId != null) retryAllowed.add(requestId)
                    val uncertain = !notFound && (error is ClientApiException && error.code == "operation_pending" ||
                        sent && (error !is ClientApiException || error.status == 0 || error.status >= 500))
                    var code = if (uncertain) "operation_unknown" else safeCode(error)
                    if (!uncertain && durableKind != null && requestId != null && error is ClientApiException && error.status in 400..499) {
                        try { removeIntent(requestId) } catch (storage: Exception) {
                            if (storage is CancellationException) throw storage
                            code = "operation_state_unavailable"
                        }
                    }
                    state.update { it.copy(accountAction = ShiftVpsAccountActionState(kind,
                        if (uncertain) ShiftVpsAccountActionPhase.Uncertain else ShiftVpsAccountActionPhase.Error,
                        deviceId, code, requestId)) }
                }
            } finally { mutation.unlock() }
        }
    }

    override fun openAccountLink(link: ShiftVpsAccountLink) {
        scope.launch {
            val owner = identity() ?: return@launch
            val account = state.value.accountDetails
            val url = when (link) {
                ShiftVpsAccountLink.TelegramLink -> TELEGRAM_LINK_PAGE
                ShiftVpsAccountLink.ManualPayment -> PAYMENT_PAGE
                ShiftVpsAccountLink.LegacySettlement -> REFERRAL_PAGE
                ShiftVpsAccountLink.Privacy -> "https://shiftvps.ru/privacy"
                ShiftVpsAccountLink.Terms -> "https://shiftvps.ru/terms"
                ShiftVpsAccountLink.SupportEmail -> "mailto:${account?.support?.email ?: SHIFT_VPS_SUPPORT_EMAIL}"
                ShiftVpsAccountLink.SupportTelegram -> account?.support?.telegramUrl
                ShiftVpsAccountLink.Windows -> account?.downloads?.windows
                ShiftVpsAccountLink.Android -> account?.downloads?.android
                ShiftVpsAccountLink.MacArm64 -> account?.downloads?.macosArm64
                ShiftVpsAccountLink.MacAmd64 -> account?.downloads?.macosAmd64
            }
            if (url != null && current(owner)) openUrl(url)
        }
    }

    override fun dismissAccountAction() {
        val action = state.value.accountAction
        if (!action.busy && action.phase != ShiftVpsAccountActionPhase.Uncertain &&
            !(action.kind == ShiftVpsAccountActionKind.Checkout && action.requestId != null)) {
            state.update { it.copy(accountAction = ShiftVpsAccountActionState()) }
        }
    }

    fun reset() { ++revision; refreshJob?.cancel(); mutationJob?.cancel(); detailsIdentity = null; retryAllowed.clear() }

    private fun inputError() {
        if (!state.value.accountAction.busy && state.value.accountAction.phase != ShiftVpsAccountActionPhase.Uncertain) state.update { it.copy(accountAction = ShiftVpsAccountActionState(
            phase = ShiftVpsAccountActionPhase.Error, errorCode = "invalid_request")) }
    }

    private suspend fun current(owner: AccountIdentity): Boolean = owner.same(identity()) && state.value.signedIn
    private fun details(): ShiftVpsFullAccount = state.value.accountDetails ?: throw ClientApiException("account_details_unavailable")
    private suspend fun savedIntents(): List<SavedAccountIntent> = try {
        val raw = intents.load()
        require(raw.length <= 32768)
        if (raw.isBlank()) emptyList() else clientJson.decodeFromString<List<SavedAccountIntent>>(raw).also { saved ->
            require(saved.size <= 30 && saved.map { it.requestId }.distinct().size == saved.size)
            saved.forEach {
                require(it.accountId > 0 && it.kind in setOf("device_add", "checkout", "payout"))
                requireRequestId(it.requestId)
                require(it.fingerprint.matches(Regex("[a-f0-9]{64}")))
            }
        }
    } catch (error: Exception) {
        if (error is CancellationException) throw error
        throw ClientApiException("operation_state_unavailable")
    }
    private suspend fun saveIntents(value: List<SavedAccountIntent>) {
        try { intents.save(clientJson.encodeToString(ListSerializer(SavedAccountIntent.serializer()), value)) }
        catch (error: Exception) {
            if (error is CancellationException) throw error
            throw ClientApiException("operation_state_unavailable")
        }
    }
    private suspend fun removeIntent(requestId: String) { saveIntents(savedIntents().filterNot { it.requestId == requestId }) }
    private fun applyOperation(operation: ShiftVpsOperation) {
        state.update { current -> current.copy(accountDetails = current.accountDetails?.let {
            it.copy(pendingOperations = it.pendingOperations.filterNot { existing -> existing.requestId == operation.requestId } +
                if (terminal(operation)) emptyList() else listOf(operation))
        }) }
    }
    private fun terminal(operation: ShiftVpsOperation): Boolean = if (operation.kind == "checkout")
        operation.checkoutStatus in setOf("paid", "canceled", "refunded", "chargeback")
    else operation.state in setOf("complete", "failed")
    private fun actionKind(kind: String) = when (kind) {
        "device_add" -> ShiftVpsAccountActionKind.AddDevice
        "payout" -> ShiftVpsAccountActionKind.LegacyPayout
        else -> ShiftVpsAccountActionKind.Checkout
    }
    private fun safeCode(error: Exception): String = if (error is ClientApiException) error.code else "invalid_request"
    private fun fingerprint(value: String): String = MessageDigest.getInstance("SHA-256").digest(value.toByteArray())
        .joinToString("") { "%02x".format(it.toInt() and 255) }
}

internal fun accessState(active: Boolean): ShiftVpsAccessState =
    if (active) ShiftVpsAccessState.Active else ShiftVpsAccessState.Inactive
