package com.example

import android.Manifest
import android.content.ClipData
import android.content.ClipboardManager
import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.location.Location
import android.location.LocationManager
import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioFocusRequest
import android.media.AudioManager
import android.media.MediaScannerConnection
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.os.Handler
import android.os.Looper
import android.provider.MediaStore
import android.provider.Settings
import android.util.Base64
import android.webkit.JavascriptInterface
import androidx.core.content.ContextCompat
import org.json.JSONObject
import java.io.File

class WebAppBridge(
    private val context: Context,
    private val onRequestMicPermission: () -> Unit,
    private val onRequestNotifPermission: () -> Unit,
    private val onRequestLocationPermission: () -> Unit,
    private val onCallAudioStateChanged: (Boolean) -> Unit,
    private val onWebAppReady: () -> Unit = {},
    private val onStartGoogleSignIn: () -> Unit = {},
    private val onSignOutGoogle: () -> Unit = {},
    private val onPollGoogleSignInStatus: () -> String = { "{\"inProgress\":false,\"seq\":0}" }
) {
    private val mainHandler = Handler(Looper.getMainLooper())
    private val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as? AudioManager
    private var audioFocusRequest: AudioFocusRequest? = null

    @JavascriptInterface
    fun isNativeAndroidApp(): Boolean = true

    @JavascriptInterface
    fun getAppVersionCode(): Int = BuildConfig.VERSION_CODE

    @JavascriptInterface
    fun getAppVersionName(): String = BuildConfig.VERSION_NAME

    @JavascriptInterface
    fun getActiveOtaVersionInfo(): String = OtaWebUpdateManager.getStatusJson(context)

    @JavascriptInterface
    fun syncRemoteOtaConfig(
        htmlUrl: String,
        manifestUrl: String,
        otaVersion: String,
        otaUpdatedAt: Long,
        otaTitle: String,
        otaMessage: String
    ): Boolean {
        return OtaWebUpdateManager.onRemoteConfigHint(
            context = context,
            htmlUrl = htmlUrl,
            manifestUrl = manifestUrl,
            otaVersion = otaVersion,
            otaUpdatedAt = otaUpdatedAt,
            customTitle = otaTitle,
            customMessage = otaMessage
        )
    }

    @JavascriptInterface
    fun isNotificationSupported(): Boolean = true

    @JavascriptInterface
    fun notifyWebAppReady() {
        mainHandler.post { onWebAppReady() }
    }

    @JavascriptInterface
    fun hasNotificationPermission(): Boolean =
        GagehNotificationEngine.hasNotificationPermission(context)

    @JavascriptInterface
    fun requestNotificationPermission() {
        mainHandler.post { onRequestNotifPermission() }
    }

    @JavascriptInterface
    fun showStatusNotification(title: String, body: String, tag: String, urgent: Boolean): Boolean {
        if (tag.isNotBlank()) {
            SessionPrefs.markEventSeen(context, tag)
        }
        return GagehNotificationEngine.notify(context, title, body, tag, urgent)
    }

    @JavascriptInterface
    fun showStatusNotificationWithPayload(
        title: String,
        body: String,
        tag: String,
        urgent: Boolean,
        payloadJson: String
    ): Boolean {
        if (tag.isNotBlank()) {
            SessionPrefs.markEventSeen(context, tag)
        }
        return GagehNotificationEngine.notify(context, title, body, tag, urgent, payloadJson)
    }

    @JavascriptInterface
    fun playNotificationSound(kind: String) {
        GagehNotificationEngine.playSound(context, kind)
    }

    @JavascriptInterface
    fun startRingtone(kind: String) {
        GagehNotificationEngine.startRinging(context, kind, maxDurationMs = 35_000L)
    }

    @JavascriptInterface
    fun stopRingtone() {
        GagehNotificationEngine.stopRinging(context)
    }

    @JavascriptInterface
    fun getFcmToken(): String {
        val cached = FcmTokenManager.getCachedToken(context)
        if (cached.isBlank()) {
            FcmTokenManager.prefetchToken(context)
        }
        return cached
    }

    @JavascriptInterface
    fun refreshAndSyncFcmToken(): String {
        FcmTokenManager.fetchAndCacheToken(context, forceSync = true)
        return FcmTokenManager.getCachedToken(context)
    }

    @JavascriptInterface
    fun isFcmWorkerConfigured(): Boolean = FcmWorkerClient.isSecretConfigured()

    @JavascriptInterface
    fun sendFcmPushNotification(
        targetToken: String,
        title: String,
        body: String,
        type: String
    ): Boolean {
        return sendFcmPushWithTrx(targetToken, title, body, type, "")
    }

    @JavascriptInterface
    fun sendFcmPushWithTrx(
        targetToken: String,
        title: String,
        body: String,
        type: String,
        trxId: String
    ): Boolean {
        val cleanToken = targetToken.trim()
        if (cleanToken.isBlank()) return false
        FcmWorkerClient.sendPushNotificationAsync(
            targetToken = cleanToken,
            title = title,
            body = body,
            type = type,
            trxId = trxId.trim(),
            context = context.applicationContext
        )
        return true
    }

    @JavascriptInterface
    fun getFcmDiagnosticsJson(): String = FcmDiagnostics.toJson(context)

    @JavascriptInterface
    fun sendSelfTestFcmPush(): Boolean = FcmTokenManager.sendSelfTestPush(context)

    @JavascriptInterface
    fun syncBackgroundSession(
        role: String,
        userId: String,
        userName: String,
        isOnline: Boolean,
        activeOrderId: String,
        activeOrderStatus: String,
        driverBalance: Long
    ) {
        val currentServer = SessionPrefs.getSession(context).server
        val session = BackgroundSession(
            role = role,
            userId = userId,
            userName = userName,
            isOnline = isOnline,
            activeOrderId = activeOrderId,
            activeOrderStatus = activeOrderStatus,
            driverBalance = driverBalance,
            server = currentServer
        )
        SessionPrefs.saveSession(context, session)
        FcmTokenManager.fetchAndCacheToken(context.applicationContext, forceSync = false)
        if (session.isLoggedIn) {
            FcmTokenManager.syncTokenToFirestoreIfNeeded(context.applicationContext, forceSync = false)
        }
        mainHandler.post {
            val appCtx = context.applicationContext
            if (session.isLoggedIn) {
                GagehNotificationEngine.syncBackgroundState(appCtx)
            } else {
                GagehNotificationEngine.cancelAllBackground(appCtx)
            }
        }
    }

    @JavascriptInterface
    fun syncAccountServer(server: String) {
        SessionPrefs.updateAccountServer(context, server)
    }

    @JavascriptInterface
    fun saveFullAppStateSnapshot(json: String) {
        SessionPrefs.saveFullAppStateSnapshot(context, json)
    }

    @JavascriptInterface
    fun getFullAppStateSnapshot(): String =
        SessionPrefs.getFullAppStateSnapshot(context)

    @JavascriptInterface
    fun getSyncedSessionJson(): String {
        val s = SessionPrefs.getSession(context)
        val knownBal = if (s.role == "driver" && s.userId.isNotBlank()) {
            SessionPrefs.getKnownDriverBalance(context, s.userId)
        } else {
            s.driverBalance
        }
        return JSONObject().apply {
            put("loggedIn", s.isLoggedIn)
            put("role", s.role)
            put("userId", s.userId)
            put("userName", s.userName)
            put("isOnline", s.isOnline)
            put("activeOrderId", s.activeOrderId)
            put("activeOrderStatus", s.activeOrderStatus)
            put("driverBalance", if (knownBal >= 0L) knownBal else s.driverBalance)
            put("server", s.server)
        }.toString()
    }

    @JavascriptInterface
    fun syncDriverBalanceBaseline(driverId: String, balance: Long) {
        if (driverId.isNotBlank() && balance >= 0L) {
            SessionPrefs.setKnownDriverBalance(context, driverId, balance)
        }
    }

    @JavascriptInterface
    fun getKnownDriverBalance(driverId: String): Long =
        SessionPrefs.getKnownDriverBalance(context, driverId)

    @JavascriptInterface
    fun hasSeenPersistentEvent(eventKey: String): Boolean =
        SessionPrefs.hasSeenEvent(context, eventKey)

    @JavascriptInterface
    fun startGoogleSignIn() {
        mainHandler.post { onStartGoogleSignIn() }
    }

    @JavascriptInterface
    fun pollGoogleSignInStatusJson(): String = onPollGoogleSignInStatus()

    @JavascriptInterface
    fun signOutGoogleAccount() {
        mainHandler.post { onSignOutGoogle() }
    }

    @JavascriptInterface
    fun clearBackgroundSession() {
        SessionPrefs.clearSession(context)
        FcmTokenManager.clearSyncMarker(context)
        GagehNotificationEngine.stopRinging(context)
        mainHandler.post {
            onSignOutGoogle()
            GagehNotificationEngine.cancelAllBackground(context.applicationContext)
        }
    }

    @JavascriptInterface
    fun openExternalUrl(url: String) {
        val safeUrl = url.trim()
        if (safeUrl.isBlank()) return
        mainHandler.post {
            runCatching {
                val intent = Intent(Intent.ACTION_VIEW, Uri.parse(safeUrl)).apply {
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                }
                context.startActivity(intent)
            }
        }
    }

    @JavascriptInterface
    fun saveBase64ImageToGallery(dataUrl: String, fileName: String): Boolean {
        val raw = dataUrl.trim()
        if (raw.isBlank()) return false
        val base64Part = raw.substringAfter("base64,", raw)
        val bytes = runCatching { Base64.decode(base64Part, Base64.DEFAULT) }.getOrNull()
            ?.takeIf { it.isNotEmpty() } ?: return false
        val safeName = fileName.trim().ifBlank { "QRIS-Gageh-Surian.png" }
            .replace(Regex("[^A-Za-z0-9._-]"), "_")
        val mimeType = if (safeName.lowercase().endsWith(".jpg") || safeName.lowercase().endsWith(".jpeg")) {
            "image/jpeg"
        } else {
            "image/png"
        }
        return runCatching {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                val values = ContentValues().apply {
                    put(MediaStore.Images.Media.DISPLAY_NAME, safeName)
                    put(MediaStore.Images.Media.MIME_TYPE, mimeType)
                    put(MediaStore.Images.Media.RELATIVE_PATH, "${Environment.DIRECTORY_PICTURES}/GagehSurian")
                    put(MediaStore.Images.Media.IS_PENDING, 1)
                }
                val resolver = context.contentResolver
                val uri = resolver.insert(MediaStore.Images.Media.EXTERNAL_CONTENT_URI, values)
                    ?: return@runCatching false
                resolver.openOutputStream(uri)?.use { out ->
                    out.write(bytes)
                } ?: return@runCatching false
                values.clear()
                values.put(MediaStore.Images.Media.IS_PENDING, 0)
                resolver.update(uri, values, null, null)
                true
            } else {
                @Suppress("DEPRECATION")
                val dir = File(
                    Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_PICTURES),
                    "GagehSurian"
                )
                if (!dir.exists()) dir.mkdirs()
                val outFile = File(dir, safeName)
                outFile.writeBytes(bytes)
                MediaScannerConnection.scanFile(
                    context.applicationContext,
                    arrayOf(outFile.absolutePath),
                    arrayOf(mimeType),
                    null
                )
                true
            }
        }.getOrDefault(false)
    }

    @JavascriptInterface
    fun markEventNotified(eventKey: String) {
        SessionPrefs.markEventSeen(context, eventKey)
    }

    @JavascriptInterface
    fun markTopupStatus(trxId: String, status: String) {
        if (trxId.isNotBlank() && status.isNotBlank()) {
            SessionPrefs.setTopupStatus(context, trxId, status)
        }
    }

    @JavascriptInterface
    fun hasMicrophonePermission(): Boolean =
        ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.RECORD_AUDIO
        ) == PackageManager.PERMISSION_GRANTED

    @JavascriptInterface
    fun requestMicrophonePermission() {
        mainHandler.post { onRequestMicPermission() }
    }

    @JavascriptInterface
    fun hasLocationPermission(): Boolean {
        val fine = ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.ACCESS_FINE_LOCATION
        ) == PackageManager.PERMISSION_GRANTED
        val coarse = ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.ACCESS_COARSE_LOCATION
        ) == PackageManager.PERMISSION_GRANTED
        return fine || coarse
    }

    @JavascriptInterface
    fun requestLocationPermission() {
        mainHandler.post { onRequestLocationPermission() }
    }

    @JavascriptInterface
    fun isLocationServiceEnabled(): Boolean {
        val lm = context.getSystemService(Context.LOCATION_SERVICE) as? LocationManager ?: return false
        return runCatching {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                lm.isLocationEnabled
            } else {
                lm.isProviderEnabled(LocationManager.GPS_PROVIDER) ||
                    lm.isProviderEnabled(LocationManager.NETWORK_PROVIDER)
            }
        }.getOrDefault(false)
    }

    @JavascriptInterface
    @Suppress("MissingPermission")
    fun getFastNativeLocationJson(): String {
        val obj = JSONObject()
        if (!hasLocationPermission()) {
            obj.put("ok", false)
            obj.put("reason", "permission_denied")
            return obj.toString()
        }
        val lm = context.getSystemService(Context.LOCATION_SERVICE) as? LocationManager
        if (lm == null) {
            obj.put("ok", false)
            obj.put("reason", "unavailable")
            return obj.toString()
        }
        val providers = buildList {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                add(LocationManager.FUSED_PROVIDER)
            }
            add(LocationManager.GPS_PROVIDER)
            add(LocationManager.NETWORK_PROVIDER)
            add(LocationManager.PASSIVE_PROVIDER)
        }
        var best: Location? = null
        val now = System.currentTimeMillis()
        for (p in providers) {
            val loc = runCatching { lm.getLastKnownLocation(p) }.getOrNull() ?: continue
            if (loc.latitude == 0.0 && loc.longitude == 0.0) continue
            if (best == null) {
                best = loc
                continue
            }
            val locAge = now - loc.time
            val bestAge = now - best.time
            val locFresh = locAge in 0..180_000
            val bestFresh = bestAge in 0..180_000
            if (locFresh && !bestFresh) {
                best = loc
            } else if (locFresh == bestFresh && loc.accuracy < best.accuracy) {
                best = loc
            }
        }
        if (best == null) {
            obj.put("ok", false)
            obj.put("reason", if (isLocationServiceEnabled()) "no_fix" else "location_off")
            return obj.toString()
        }
        obj.put("ok", true)
        obj.put("lat", best.latitude)
        obj.put("lng", best.longitude)
        obj.put("accuracy", best.accuracy.toDouble())
        obj.put("ageMs", (now - best.time).coerceAtLeast(0L))
        obj.put("provider", best.provider ?: "native")
        return obj.toString()
    }

    @JavascriptInterface
    fun canScheduleExactBackgroundAlarms(): Boolean =
        GagehNotificationEngine.canScheduleExactAlarms(context)

    @JavascriptInterface
    fun isBatteryOptimizationIgnored(): Boolean =
        GagehNotificationEngine.isIgnoringBatteryOptimizations(context)

    @JavascriptInterface
    fun requestIgnoreBatteryOptimization() {
        mainHandler.post {
            GagehNotificationEngine.requestIgnoreBatteryOptimization(context)
        }
    }

    @JavascriptInterface
    fun openBatteryOptimizationSettings() {
        mainHandler.post {
            GagehNotificationEngine.openBatteryOptimizationSettings(context)
        }
    }

    @JavascriptInterface
    fun requestExactBackgroundAlarmPermission() {
        mainHandler.post {
            GagehNotificationEngine.requestExactAlarmPermission(context)
        }
    }

    @JavascriptInterface
    fun setCallAudioMode(inCall: Boolean, speakerOn: Boolean) {
        mainHandler.post {
            onCallAudioStateChanged(inCall)
            val am = audioManager ?: return@post
            try {
                if (inCall) {
                    GagehNotificationEngine.stopRinging(context)
                    requestCallAudioFocus(am)
                    am.mode = AudioManager.MODE_IN_COMMUNICATION
                    applySpeakerRouting(am, speakerOn)
                } else {
                    clearSpeakerRouting(am)
                    am.mode = AudioManager.MODE_NORMAL
                    abandonCallAudioFocus(am)
                }
            } catch (_: Exception) {
            }
        }
    }

    @JavascriptInterface
    fun setSpeakerphoneOn(speakerOn: Boolean) {
        mainHandler.post {
            val am = audioManager ?: return@post
            try {
                applySpeakerRouting(am, speakerOn)
            } catch (_: Exception) {
            }
        }
    }

    @JavascriptInterface
    fun copyToClipboard(text: String): Boolean {
        return try {
            val clipboard = context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager
                ?: return false
            clipboard.setPrimaryClip(ClipData.newPlainText("Gageh Surian", text))
            true
        } catch (_: Exception) {
            false
        }
    }

    @JavascriptInterface
    fun openAppSettings() {
        mainHandler.post {
            GagehNotificationEngine.openAppSettings(context)
        }
    }

    @JavascriptInterface
    fun openAppNotificationSettings() {
        mainHandler.post {
            GagehNotificationEngine.openAppNotificationSettings(context)
        }
    }

    @JavascriptInterface
    fun openOemAutostartSettings() {
        mainHandler.post {
            GagehNotificationEngine.openOemAutostartOrAppSettings(context)
        }
    }

    @JavascriptInterface
    fun canUseFullScreenIntent(): Boolean =
        GagehNotificationEngine.canUseFullScreenIntent(context)

    @JavascriptInterface
    fun requestFullScreenIntentPermission() {
        mainHandler.post {
            GagehNotificationEngine.requestFullScreenIntentPermission(context)
        }
    }

    @JavascriptInterface
    fun cancelOrderNotification(trxId: String) {
        GagehNotificationEngine.cancelOrderNotification(context, trxId)
    }

    @JavascriptInterface
    fun clearIncomingOrderNotifications() {
        GagehNotificationEngine.clearIncomingOrderNotifications(context)
    }

    fun releaseAudioState() {
        GagehNotificationEngine.stopRinging(context)
        val am = audioManager ?: return
        try {
            clearSpeakerRouting(am)
            am.mode = AudioManager.MODE_NORMAL
            abandonCallAudioFocus(am)
        } catch (_: Exception) {
        }
    }

    private fun requestCallAudioFocus(am: AudioManager) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val focusReq = audioFocusRequest ?: AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT)
                .setAudioAttributes(
                    AudioAttributes.Builder()
                        .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
                        .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                        .build()
                )
                .build()
                .also { audioFocusRequest = it }
            am.requestAudioFocus(focusReq)
        } else {
            @Suppress("DEPRECATION")
            am.requestAudioFocus(null, AudioManager.STREAM_VOICE_CALL, AudioManager.AUDIOFOCUS_GAIN_TRANSIENT)
        }
    }

    private fun abandonCallAudioFocus(am: AudioManager) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            audioFocusRequest?.let { am.abandonAudioFocusRequest(it) }
        } else {
            @Suppress("DEPRECATION")
            am.abandonAudioFocus(null)
        }
    }

    private fun applySpeakerRouting(am: AudioManager, speakerOn: Boolean) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            val targetType = if (speakerOn) {
                AudioDeviceInfo.TYPE_BUILTIN_SPEAKER
            } else {
                AudioDeviceInfo.TYPE_BUILTIN_EARPIECE
            }
            val device = am.availableCommunicationDevices.firstOrNull { it.type == targetType }
            if (device != null) {
                am.setCommunicationDevice(device)
            } else {
                @Suppress("DEPRECATION")
                am.isSpeakerphoneOn = speakerOn
            }
        } else {
            @Suppress("DEPRECATION")
            am.isSpeakerphoneOn = speakerOn
        }
    }

    private fun clearSpeakerRouting(am: AudioManager) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            am.clearCommunicationDevice()
        } else {
            @Suppress("DEPRECATION")
            am.isSpeakerphoneOn = false
        }
    }
}
