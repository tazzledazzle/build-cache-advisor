package com.buildadvisor.ingest

import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.routing.*
import io.ktor.server.response.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.serialization.kotlinx.json.*
import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation as ClientContentNegotiation
import io.ktor.client.plugins.auth.*
import io.ktor.client.plugins.auth.providers.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import kotlinx.coroutines.*
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import org.apache.kafka.clients.producer.*
import java.util.Properties

fun main() {
    embeddedServer(Netty, port = 8080, module = Application::module).start(wait = true)
}

fun Application.module() {
    install(ContentNegotiation) { json() }

    val config = IngestConfig.fromEnv()
    val kafka = KafkaProducerFactory.create(config.kafkaBootstrapServers)
    val develocityClient = DevelocityClient(config)

    // Start background polling coroutine
    launch {
        develocityClient.pollBuilds(kafka)
    }

    routing {
        get("/health") { call.respondText("ok") }
        get("/metrics") { call.respondText(MetricsRegistry.scrape()) }
    }
}

// ── Configuration ────────────────────────────────────────────────────────────

data class IngestConfig(
    val develocityHost: String,
    val develocityToken: String,
    val kafkaBootstrapServers: String,
    val pollIntervalMs: Long,
    val maxBuildsPerPoll: Int,
) {
    companion object {
        fun fromEnv() = IngestConfig(
            develocityHost = System.getenv("DEVELOCITY_HOST") ?: error("DEVELOCITY_HOST required"),
            develocityToken = System.getenv("DEVELOCITY_TOKEN") ?: error("DEVELOCITY_TOKEN required"),
            kafkaBootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS") ?: "kafka:9092",
            pollIntervalMs = System.getenv("POLL_INTERVAL_MS")?.toLong() ?: 30_000L,
            maxBuildsPerPoll = System.getenv("MAX_BUILDS_PER_POLL")?.toInt() ?: 100,
        )
    }
}

// ── Kafka ────────────────────────────────────────────────────────────────────

object KafkaProducerFactory {
    fun create(bootstrapServers: String): KafkaProducer<String, String> {
        val props = Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
            put(ProducerConfig.ACKS_CONFIG, "all")
            put(ProducerConfig.RETRIES_CONFIG, 3)
            put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
        }
        return KafkaProducer(props)
    }
}

// ── Develocity Client ────────────────────────────────────────────────────────

class DevelocityClient(private val config: IngestConfig) {
    private val http = HttpClient(CIO) {
        install(ClientContentNegotiation) { json() }
        install(Auth) {
            bearer {
                loadTokens { BearerTokens(config.develocityToken, "") }
            }
        }
    }

    suspend fun pollBuilds(kafka: KafkaProducer<String, String>) {
        var cursor: String? = null
        while (true) {
            try {
                val page = fetchBuildsPage(cursor)
                page.builds.forEach { build ->
                    publishBuildEvent(kafka, build)
                }
                cursor = page.nextCursor
                MetricsRegistry.increment("ingest.builds.polled", page.builds.size.toLong())
            } catch (e: Exception) {
                MetricsRegistry.increment("ingest.poll.errors")
                println("Poll error: ${e.message}")
            }
            delay(config.pollIntervalMs)
        }
    }

    private suspend fun fetchBuildsPage(cursor: String?): BuildsPage {
        val response = http.get("${config.develocityHost}/api/builds") {
            if (cursor != null) parameter("since", cursor)
            parameter("maxBuilds", config.maxBuildsPerPoll)
        }
        return Json.decodeFromString(response.bodyAsText())
    }

    private fun publishBuildEvent(kafka: KafkaProducer<String, String>, build: BuildSummary) {
        val record = ProducerRecord("build-scans", build.id, Json.encodeToString(BuildSummary.serializer(), build))
        kafka.send(record) { meta, ex ->
            if (ex != null) println("Kafka send error for build ${build.id}: ${ex.message}")
        }
    }
}

// ── Domain Models ────────────────────────────────────────────────────────────

@Serializable
data class BuildsPage(
    val builds: List<BuildSummary>,
    val nextCursor: String? = null,
)

@Serializable
data class BuildSummary(
    val id: String,
    val buildToolType: String,          // "gradle" | "bazel"
    val buildStartTime: Long,
    val buildDuration: Long,
    val requestedTasks: List<String>,
    val buildOutcome: String,
    val taskExecution: TaskExecutionSummary? = null,
    val environment: BuildEnvironment? = null,
)

@Serializable
data class TaskExecutionSummary(
    val total: Int,
    val avoidedUpToDate: Int,
    val avoidedFromCache: Int,
    val executed: Int,
    val notCacheable: Int,
    val cacheHitRate: Double,
)

@Serializable
data class BuildEnvironment(
    val username: String? = null,
    val hostname: String? = null,
    val os: String? = null,
    val gradleVersion: String? = null,
)

// ── Metrics (simple Prometheus text format) ──────────────────────────────────

object MetricsRegistry {
    private val counters = mutableMapOf<String, Long>()

    fun increment(name: String, amount: Long = 1) {
        counters.merge(name, amount, Long::plus)
    }

    fun scrape(): String = counters.entries
        .joinToString("\n") { (k, v) -> "${k.replace(".", "_")} $v" }
}
