package com.churgroup.churpaydemo

import android.app.Activity
import android.content.Intent
import android.os.Bundle

/**
 * What the home-screen icon opens (founder 2026-11-02: 'yes do both').
 *
 * MainActivity is singleTask, so starting it again clears every screen above it. Tapping the icon while a giver was on
 * Paystack's page (Chrome's tab, opened inside the app's task) closed that page, and a giver who had gone to approve
 * the card in their banking app could never finish (NewLife, 1 Nov 2026).
 *
 * This activity is the task's root, so a plain icon tap later just brings the task back as it was. When the task was
 * started some other way (a link) Android puts this activity on top instead: it finishes at once and the screen under
 * it, Paystack's page or the app, is shown. Anything carrying data (a notification tap reuses the launch intent with
 * the response in its extras) goes on to MainActivity exactly as before.
 */
class LauncherActivity : Activity() {
  override fun onCreate(savedInstanceState: Bundle?) {
    super.onCreate(savedInstanceState)
    val plainIconTap = intent?.action == Intent.ACTION_MAIN &&
      intent?.hasCategory(Intent.CATEGORY_LAUNCHER) == true &&
      intent?.data == null &&
      (intent?.extras?.isEmpty ?: true)
    if (!isTaskRoot && plainIconTap) {
      finish()
      overridePendingTransition(0, 0)
      return
    }
    startActivity(Intent(intent).setClass(this, MainActivity::class.java))
    finish()
    overridePendingTransition(0, 0)
  }
}
