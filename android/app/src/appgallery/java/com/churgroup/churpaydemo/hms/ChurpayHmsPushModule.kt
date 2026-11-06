package com.churgroup.churpaydemo.hms

import com.facebook.react.bridge.Promise
import com.facebook.react.bridge.ReactApplicationContext
import com.facebook.react.bridge.ReactContextBaseJavaModule
import com.facebook.react.bridge.ReactMethod
import com.huawei.hms.aaid.HmsInstanceId
import com.huawei.hms.api.ConnectionResult
import com.huawei.hms.api.HuaweiApiAvailability

/**
 * Huawei Push Kit for the AppGallery build only (founder 2026-11-06: Huawei phones without Google services need
 * notifications). Compiled only when CHURPAY_APPGALLERY=1; the Play build never contains it. JS: NativeModules.ChurpayHmsPush.
 */
class ChurpayHmsPushModule(private val context: ReactApplicationContext) : ReactContextBaseJavaModule(context) {
  override fun getName() = "ChurpayHmsPush"

  /** True when Huawei Mobile Services (HMS Core) can be used on this phone. */
  @ReactMethod
  fun isAvailable(promise: Promise) {
    try {
      promise.resolve(HuaweiApiAvailability.getInstance().isHuaweiMobileServicesAvailable(context) == ConnectionResult.SUCCESS)
    } catch (e: Throwable) {
      promise.resolve(false)
    }
  }

  /** This phone's Push Kit token; "" when Huawei hands it over later. getToken blocks, so it runs off the UI thread. */
  @ReactMethod
  fun getToken(promise: Promise) {
    Thread {
      try {
        val token = HmsInstanceId.getInstance(context).getToken(APP_ID, "HCM")
        promise.resolve(token ?: "")
      } catch (e: Throwable) {
        promise.reject("HMS_TOKEN", e.message ?: "Huawei push token unavailable", e)
      }
    }.start()
  }

  companion object {
    // AppGallery Connect › Project settings › App ID (not a secret)
    const val APP_ID = "6917621110108510816"
  }
}
