package com.buildadvisor.bff

import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.routing.*
import io.ktor.server.response.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.server.plugins.cors.routing.*
import io.ktor.serialization.kotlinx.json.*
import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation as ClientCN
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.server.sse.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*

fun main() {
    embeddedServer(Netty, port = 8083, module = Application::module).start(wait = true)
}

fun Application.module() {
    install(ContentNegotiation) { json() }
    install(SSE)
    install(CORS) {
        anyHost()
        allowHeader(HttpHeaders.ContentType)
        allowMethod(HttpMethod.Get)
        allowMethod(HttpMethod.Post)
    }

    val config = BffConfig.fromEnv()
    val upstream = UpstreamClients(config)

    routing {
        get("/health") { call.respondText("ok") }

        // Aggregate dashboard data from all upstream services in parallel
        get("/api/dashboard") {
            val (hitRate, patterns, recommendations) = coroutineScope {
                val hr   = async { upstream.getHitRate() }
                val pat  = async { upstream.getPatterns() }
                val recs = async { upstream.getRecommendations() }
                Triple(hr.await(), pat.await(), recs.await())
            }
            call.respond(DashboardResponse(hitRate, patterns, recommendations))
        }

        // Server-Sent Events — pushes live metric updates every 15s
        sse("/api/live") {
            while (true) {
                val hitRate = upstream.getHitRate()
                send(ServerSentEvent(
                    data = Json.encodeToString(LiveMetricEvent.serializer(), LiveMetricEvent(
                        hitRate = hitRate.hitRate,
                        buildCount = hitRate.buildCount,
                    )),
                    event = "metric",
                ))
                delay(15_000)
            }
        }

        // Proxy: trigger recommendation agent run
        post("/api/recommendations/run") {
            val result = upstream.triggerRecommendationRun()
            call.respondText(result, ContentType.Application.Json)
        }

        // Proxy: approve recommendations (human review gate)
        post("/api/recommendations/approve") {
            val result = upstream.approveRecommendations()
            call.respondText(result, ContentType.Application.Json)
        }
    }
}

// ── Config ────────────────────────────────────────────────────────────────────

data class BffConfig(
    val analysisEngineUrl: String,
    val recommendationServiceUrl: String,
) {
    companion object {
        fun fromEnv() = BffConfig(
            analysisEngineUrl      = System.getenv("ANALYSIS_ENGINE_URL") ?: "http://analysis-engine:8081",
            recommendationServiceUrl = System.getenv("RECOMMENDATION_SERVICE_URL") ?: "http://recommendation-service:8082",
        )
    }
}

// ── Upstream HTTP Clients ────────────────────────────────────────────────────

class UpstreamClients(private val config: BffConfig) {
    private val http = HttpClient(CIO) {
        install(ClientCN) { json() }
    }

    suspend fun getHitRate(): HitRateResponse {
        val resp = http.get("${config.analysisEngineUrl}/hit-rate")
        return Json.decodeFromString(resp.bodyAsText())
    }

    suspend fun getPatterns(): PatternsResponse {
        val resp = http.get("${config.analysisEngineUrl}/patterns")
        return Json.decodeFromString(resp.bodyAsText())
    }

    suspend fun getRecommendations(): JsonObject {
        val resp = http.post("${config.recommendationServiceUrl}/run/sync")
        return Json.decodeFromString(resp.bodyAsText())
    }

    suspend fun triggerRecommendationRun(): String {
        val resp = http.post("${config.recommendationServiceUrl}/run")
        return resp.bodyAsText()
    }

    suspend fun approveRecommendations(): String {
        val resp = http.post("${config.recommendationServiceUrl}/approve")
        return resp.bodyAsText()
    }
}

// ── Response Models ───────────────────────────────────────────────────────────

@Serializable
data class HitRateResponse(
    val hitRate: Double,
    val windowDays: Int = 7,
    val buildCount: Int = 0,
)

@Serializable
data class PatternsResponse(
    val windowDays: Int,
    val since: String,
    val patterns: List<JsonObject>,
)

@Serializable
data class DashboardResponse(
    val hitRate: HitRateResponse,
    val patterns: PatternsResponse,
    val recommendations: JsonObject,
)

@Serializable
data class LiveMetricEvent(
    val hitRate: Double,
    val buildCount: Int,
    val timestamp: Long = System.currentTimeMillis(),
)
