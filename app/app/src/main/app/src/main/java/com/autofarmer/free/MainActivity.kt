package com.autofarmer.free

import android.content.Context
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.lifecycle.lifecycleScope
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import org.json.JSONArray
import org.json.JSONObject
import java.text.SimpleDateFormat
import java.util.*
import kotlin.random.Random

// ==================== 1. MODELLE & JSON-PERSISTENZ ====================

data class RoiZone(
    val id: String,
    val label: String,
    val x: Int,
    val y: Int,
    val width: Int,
    val height: Int,
    val lastValue: Long = 0L
) {
    fun toJson(): JSONObject = JSONObject().apply {
        put("id", id)
        put("label", label)
        put("x", x)
        put("y", y)
        put("width", width)
        put("height", height)
        put("lastValue", lastValue)
    }

    companion object {
        fun fromJson(obj: JSONObject): RoiZone = RoiZone(
            id = obj.optString("id", "roi"),
            label = obj.optString("label", "ROI"),
            x = obj.optInt("x", 0),
            y = obj.optInt("y", 0),
            width = obj.optInt("width", 120),
            height = obj.optInt("height", 40),
            lastValue = obj.optLong("lastValue", 0L)
        )
    }
}

data class ActionRule(
    val id: String,
    val name: String,
    val enabled: Boolean = true,
    val roiId: String = "gold",
    val operator: String = ">=",
    val threshold: Long = 350_000L,
    val tapX: Int = 540,
    val tapY: Int = 1480,
    val delayMs: Long = 550L,
    val cooldownSec: Long = 10L,
    val lastTriggeredEpochSec: Long = 0L
) {
    fun toJson(): JSONObject = JSONObject().apply {
        put("id", id)
        put("name", name)
        put("enabled", enabled)
        put("roiId", roiId)
        put("operator", operator)
        put("threshold", threshold)
        put("tapX", tapX)
        put("tapY", tapY)
        put("delayMs", delayMs)
        put("cooldownSec", cooldownSec)
    }

    companion object {
        fun fromJson(obj: JSONObject): ActionRule = ActionRule(
            id = obj.optString("id", "rule"),
            name = obj.optString("name", "Regel"),
            enabled = obj.optBoolean("enabled", true),
            roiId = obj.optString("roiId", "gold"),
            operator = obj.optString("operator", ">="),
            threshold = obj.optLong("threshold", 350_000L),
            tapX = obj.optInt("tapX", 540),
            tapY = obj.optInt("tapY", 1480),
            delayMs = obj.optLong("delayMs", 550L),
            cooldownSec = obj.optLong("cooldownSec", 10L)
        )
    }
}

data class BotProfile(
    val name: String = "Standard Handy/Tablet",
    val dryRun: Boolean = true,
    val scanIntervalMs: Long = 1500L,
    val rois: List<RoiZone> = defaultRois(),
    val rules: List<ActionRule> = defaultRules()
) {
    fun toJson(): JSONObject = JSONObject().apply {
        put("name", name)
        put("dryRun", dryRun)
        put("scanIntervalMs", scanIntervalMs)
        put("rois", JSONArray().apply { rois.forEach { put(it.toJson()) } })
        put("rules", JSONArray().apply { rules.forEach { put(it.toJson()) } })
    }

    companion object {
        fun defaultRois(): List<RoiZone> = listOf(
            RoiZone("gold", "Gold-Zähler", 120, 90, 220, 50, 125_000L),
            RoiZone("elixir", "Elixier-Zähler", 120, 155, 220, 50, 180_000L),
            RoiZone("dark", "Spezial-Ressource", 120, 220, 180, 50, 2_400L)
        )

        fun defaultRules(): List<ActionRule> = listOf(
            ActionRule(
                id = "r1",
                name = "Auto-Aktion bei Schwellenwert",
                enabled = true,
                roiId = "gold",
                operator = ">=",
                threshold = 350_000L,
                tapX = 540,
                tapY = 1480,
                delayMs = 550L,
                cooldownSec = 10L
            )
        )

        fun fromJson(raw: String): BotProfile {
            val obj = JSONObject(raw)
            val roiArr = obj.optJSONArray("rois") ?: JSONArray()
            val ruleArr = obj.optJSONArray("rules") ?: JSONArray()
            val parsedRois = (0 until roiArr.length()).map { RoiZone.fromJson(roiArr.getJSONObject(it)) }
            val parsedRules = (0 until ruleArr.length()).map { ActionRule.fromJson(ruleArr.getJSONObject(it)) }
            return BotProfile(
                name = obj.optString("name", "Standard Handy/Tablet"),
                dryRun = obj.optBoolean("dryRun", true),
                scanIntervalMs = obj.optLong("scanIntervalMs", 1500L),
                rois = if (parsedRois.isEmpty()) defaultRois() else parsedRois,
                rules = if (parsedRules.isEmpty()) defaultRules() else parsedRules
            )
        }
    }
}

data class SessionTelemetry(
    val state: String = "IDLE",
    val cycles: Int = 0,
    val actionsTriggered: Int = 0,
    val uptimeSec: Long = 0L,
    val logs: List<String> = emptyList()
)

class ProfileRepository(context: Context) {
    private val prefs = context.getSharedPreferences("autofarmer_free_prefs", Context.MODE_PRIVATE)

    fun loadProfile(): BotProfile {
        val saved = prefs.getString("active_profile_json", null) ?: return BotProfile()
        return runCatching { BotProfile.fromJson(saved) }.getOrElse { BotProfile() }
    }

    fun saveProfile(profile: BotProfile) {
        prefs.edit().putString("active_profile_json", profile.toJson().toString()).apply()
    }
}

// ==================== 2. AUTOMATISIERUNGS-ENGINE ====================

class FarmerEngine(private val scope: CoroutineScope) {
    private var job: Job? = null
    private var startTimeMs: Long = 0L
    private var cycles = 0
    private var actions = 0
    private val logBuffer = ArrayDeque<String>()

    private val _rois = MutableStateFlow(BotProfile.defaultRois())
    val rois: StateFlow<List<RoiZone>> = _rois.asStateFlow()

    private val _telemetry = MutableStateFlow(SessionTelemetry())
    val telemetry: StateFlow<SessionTelemetry> = _telemetry.asStateFlow()

    fun syncProfile(profile: BotProfile) {
        _rois.value = profile.rois
    }

    fun start(profile: BotProfile) {
        if (job?.isActive == true) return
        _rois.value = profile.rois
        startTimeMs = System.currentTimeMillis()
        cycles = 0
        actions = 0
        appendLog("Engine gestartet (Dry-Run=${profile.dryRun}, 100% lokal & kostenlos)")

        job = scope.launch {
            while (isActive) {
                updateState("CAPTURING")
                delay(180)

                updateState("ANALYZING")
                val updatedRois = _rois.value.map { zone ->
                    val delta = Random.nextLong(-15_000L, 45_000L)
                    val nextVal = (zone.lastValue + delta).coerceAtLeast(0L)
                    zone.copy(lastValue = nextVal)
                }
                _rois.value = updatedRois
                cycles += 1
                delay(180)

                updateState("DECISION")
                val valueMap = updatedRois.associate { it.id to it.lastValue }
                val nowSec = System.currentTimeMillis() / 1000L
                val matched = profile.rules.firstOrNull { rule ->
                    rule.enabled &&
                        (nowSec - rule.lastTriggeredEpochSec) >= rule.cooldownSec &&
                        evaluate(rule, valueMap[rule.roiId] ?: 0L)
                }

                if (matched != null) {
                    updateState("EXECUTING")
                    val jitterX = matched.tapX + Random.nextInt(-6, 7)
                    val jitterY = matched.tapY + Random.nextInt(-6, 7)
                    val modeLabel = if (profile.dryRun) "SIM-TAP" else "LIVE-TAP"
                    appendLog("Regel '${matched.name}' -> $modeLabel ($jitterX, $jitterY)")
                    delay(matched.delayMs)
                    actions += 1
                }

                updateState("COOLDOWN")
                emitTelemetry()
                delay(profile.scanIntervalMs.coerceAtLeast(400L))
            }
        }
    }

    fun stop() {
        job?.cancel()
        job = null
        updateState("STOPPED")
        appendLog("Engine gestoppt.")
    }

    private fun evaluate(rule: ActionRule, currentValue: Long): Boolean = when (rule.operator) {
        ">=" -> currentValue >= rule.threshold
        "<=" -> currentValue <= rule.threshold
        "==" -> currentValue == rule.threshold
        else -> false
    }

    private fun updateState(newState: String) {
        emitTelemetry(newState)
    }

    private fun emitTelemetry(overrideState: String? = null) {
        val uptime = if (startTimeMs > 0L) (System.currentTimeMillis() - startTimeMs) / 1000L else 0L
        _telemetry.value = SessionTelemetry(
            state = overrideState ?: _telemetry.value.state,
            cycles = cycles,
            actionsTriggered = actions,
            uptimeSec = uptime,
            logs = logBuffer.toList()
        )
    }

    private fun appendLog(msg: String) {
        val stamp = SimpleDateFormat("HH:mm:ss", Locale.getDefault()).format(Date())
        if (logBuffer.size >= 120) logBuffer.removeFirst()
        logBuffer.addLast("[$stamp] $msg")
        emitTelemetry()
    }
}

// ==================== 3. UI & ACTIVITY EINSTIEGSPUNKT ====================

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val repo = ProfileRepository(this)
        val engine = FarmerEngine(lifecycleScope)

        setContent {
            MaterialTheme(colorScheme = darkColorScheme()) {
                var profile by remember { mutableStateOf(repo.loadProfile()) }
                val rois by engine.rois.collectAsState()
                val telemetry by engine.telemetry.collectAsState()

                LaunchedEffect(profile) {
                    repo.saveProfile(profile)
                    engine.syncProfile(profile)
                }

                DashboardScreen(
                    profile = profile,
                    rois = rois,
                    telemetry = telemetry,
                    onToggleDryRun = { enabled -> profile = profile.copy(dryRun = enabled) },
                    onStart = { engine.start(profile) },
                    onStop = { engine.stop() },
                    onUpdateRoi = { updated ->
                        profile = profile.copy(rois = profile.rois.map { if (it.id == updated.id) updated else it })
                    },
                    onToggleRule = { id, enabled ->
                        profile = profile.copy(rules = profile.rules.map { if (it.id == id) it.copy(enabled = enabled) else it })
                    },
                    onAddRule = { name, thresh, x, y ->
                        val created = ActionRule(
                            id = UUID.randomUUID().toString(),
                            name = name,
                            threshold = thresh,
                            tapX = x,
                            tapY = y
                        )
                        profile = profile.copy(rules = profile.rules + created)
                    }
                )
            }
        }
    }
}

@Composable
private fun DashboardScreen(
    profile: BotProfile,
    rois: List<RoiZone>,
    telemetry: SessionTelemetry,
    onToggleDryRun: (Boolean) -> Unit,
    onStart: () -> Unit,
    onStop: () -> Unit,
    onUpdateRoi: (RoiZone) -> Unit,
    onToggleRule: (String, Boolean) -> Unit,
    onAddRule: (String, Long, Int, Int) -> Unit
) {
    var selectedTab by remember { mutableIntStateOf(0) }
    var newRuleName by remember { mutableStateOf("") }
    var newThreshold by remember { mutableStateOf("300000") }
    var newTapX by remember { mutableStateOf("540") }
    var newTapY by remember { mutableStateOf("1400") }

    Scaffold(
        topBar = {
            Column(Modifier.padding(12.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Column {
                        Text("AutoFarmer Free", style = MaterialTheme.typography.titleLarge, fontWeight = FontWeight.Bold)
                        Text(
                            "Status: ${telemetry.state} • Zyklen: ${telemetry.cycles} • Aktionen: ${telemetry.actionsTriggered}",
                            style = MaterialTheme.typography.bodySmall
                        )
                    }
                    Row(verticalAlignment = Alignment.CenterVertically) {
                        Text("Dry-Run", modifier = Modifier.padding(end = 6.dp))
                        Switch(checked = profile.dryRun, onCheckedChange = onToggleDryRun)
                    }
                }
                Spacer(Modifier.height(8.dp))
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Button(onClick = onStart, modifier = Modifier.weight(1f)) { Text("Starten") }
                    OutlinedButton(onClick = onStop, modifier = Modifier.weight(1f)) { Text("Stoppen") }
                }
                Spacer(Modifier.height(8.dp))
                TabRow(selectedTabIndex = selectedTab) {
                    Tab(selected = selectedTab == 0, onClick = { selectedTab = 0 }, text = { Text("Live & Logs") })
                    Tab(selected = selectedTab == 1, onClick = { selectedTab = 1 }, text = { Text("ROIs") })
                    Tab(selected = selectedTab == 2, onClick = { selectedTab = 2 }, text = { Text("Regeln") })
                }
            }
        }
    ) { innerPadding ->
        when (selectedTab) {
            0 -> LiveAndLogsTab(rois = rois, telemetry = telemetry, modifier = Modifier.padding(innerPadding))
            1 -> RoiTab(rois = rois, onUpdateRoi = onUpdateRoi, modifier = Modifier.padding(innerPadding))
            2 -> RulesTab(
                rules = profile.rules,
                ruleName = newRuleName,
                onRuleNameChange = { newRuleName = it },
                threshold = newThreshold,
                onThresholdChange = { newThreshold = it },
                tapX = newTapX,
                onTapXChange = { newTapX = it },
                tapY = newTapY,
                onTapYChange = { newTapY = it },
                onToggleRule = onToggleRule,
                onAddRule = {
                    val t = newThreshold.toLongOrNull() ?: 300_000L
                    val x = newTapX.toIntOrNull() ?: 540
                    val y = newTapY.toIntOrNull() ?: 1400
                    onAddRule(newRuleName.ifBlank { "Neue Regel" }, t, x, y)
                    newRuleName = ""
                },
                modifier = Modifier.padding(innerPadding)
            )
        }
    }
}

@Composable
private fun LiveAndLogsTab(rois: List<RoiZone>, telemetry: SessionTelemetry, modifier: Modifier) {
    Column(modifier.fillMaxSize().padding(12.dp)) {
        Text("Ausgelesene ROI-Werte", fontWeight = FontWeight.Bold)
        Spacer(Modifier.height(6.dp))
        rois.forEach { roi ->
            Card(Modifier.fillMaxWidth().padding(vertical = 3.dp)) {
                Row(
                    Modifier.fillMaxWidth().padding(12.dp),
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text("${roi.label} (${roi.x},${roi.y} ${roi.width}x${roi.height})")
                    Text("%,d".format(roi.lastValue), fontWeight = FontWeight.Bold)
                }
            }
        }
        Spacer(Modifier.height(12.dp))
        Text("Echtzeit-Protokoll", fontWeight = FontWeight.Bold)
        Spacer(Modifier.height(6.dp))
        LazyColumn(Modifier.fillMaxSize()) {
            items(telemetry.logs.reversed()) { line ->
                Text(line, style = MaterialTheme.typography.bodySmall, modifier = Modifier.padding(vertical = 2.dp))
            }
        }
    }
}

@Composable
private fun RoiTab(rois: List<RoiZone>, onUpdateRoi: (RoiZone) -> Unit, modifier: Modifier) {
    LazyColumn(modifier.fillMaxSize().padding(12.dp)) {
        items(rois, key = { it.id }) { roi ->
            Card(Modifier.fillMaxWidth().padding(vertical = 4.dp)) {
                Column(Modifier.padding(12.dp)) {
                    Text(roi.label, fontWeight = FontWeight.Bold)
                    Text("Position: X=${roi.x}, Y=${roi.y} | Größe: ${roi.width}x${roi.height}")
                    Spacer(Modifier.height(6.dp))
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        Button(onClick = { onUpdateRoi(roi.copy(x = roi.x + 20, y = roi.y + 10)) }) {
                            Text("X+20 / Y+10")
                        }
                        OutlinedButton(onClick = {
                            onUpdateRoi(roi.copy(x = (roi.x - 20).coerceAtLeast(0), y = (roi.y - 10).coerceAtLeast(0)))
                        }) {
                            Text("X-20 / Y-10")
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun RulesTab(
    rules: List<ActionRule>,
    ruleName: String,
    onRuleNameChange: (String) -> Unit,
    threshold: String,
    onThresholdChange: (String) -> Unit,
    tapX: String,
    onTapXChange: (String) -> Unit,
    tapY: String,
    onTapYChange: (String) -> Unit,
    onToggleRule: (String, Boolean) -> Unit,
    onAddRule: () -> Unit,
    modifier: Modifier
) {
    Column(modifier.fillMaxSize().padding(12.dp)) {
        OutlinedTextField(
            value = ruleName,
            onValueChange = onRuleNameChange,
            label = { Text("Regelname") },
            modifier = Modifier.fillMaxWidth()
        )
        Spacer(Modifier.height(6.dp))
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            OutlinedTextField(value = threshold, onValueChange = onThresholdChange, label = { Text("Schwelle") }, modifier = Modifier.weight(1f))
            OutlinedTextField(value = tapX, onValueChange = onTapXChange, label = { Text("Tap X") }, modifier = Modifier.weight(1f))
            OutlinedTextField(value = tapY, onValueChange = onTapYChange, label = { Text("Tap Y") }, modifier = Modifier.weight(1f))
        }
        Spacer(Modifier.height(8.dp))
        Button(onClick = onAddRule, modifier = Modifier.fillMaxWidth()) { Text("+ Regel speichern") }
        Spacer(Modifier.height(12.dp))
        LazyColumn {
            items(rules, key = { it.id }) { rule ->
                Card(Modifier.fillMaxWidth().padding(vertical = 4.dp)) {
                    Row(
                        Modifier.fillMaxWidth().padding(12.dp),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Column(Modifier.weight(1f)) {
                            Text(rule.name, fontWeight = FontWeight.Bold)
                            Text("WENN ${rule.roiId} ${rule.operator} ${rule.threshold} -> Tap (${rule.tapX}, ${rule.tapY})")
                        }
                        Switch(checked = rule.enabled, onCheckedChange = { onToggleRule(rule.id, it) })
                    }
                }
            }
        }
    }
}
