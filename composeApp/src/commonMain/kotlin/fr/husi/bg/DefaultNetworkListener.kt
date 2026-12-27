package fr.husi.bg

expect object DefaultNetworkListener {
    suspend fun start(key: Any, listener: suspend () -> Unit)
    suspend fun watchConnectivity(key: Any, listener: (Boolean) -> Unit)
    suspend fun stop(key: Any)
}
