package com.churgroup.churpaydemo.labelprinter

import android.graphics.Bitmap
import android.graphics.Color
import android.graphics.Matrix
import android.graphics.pdf.PdfRenderer
import android.net.Uri
import android.os.ParcelFileDescriptor
import com.facebook.react.bridge.Arguments
import com.facebook.react.bridge.Promise
import com.facebook.react.bridge.ReactApplicationContext
import com.facebook.react.bridge.ReactContextBaseJavaModule
import com.facebook.react.bridge.ReactMethod
import java.io.ByteArrayOutputStream
import java.io.File
import java.net.Inet4Address
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.Socket
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Prints kiosk labels straight to a Brother QL label printer on the church Wi-Fi, the way the iPad kiosk
 * does with Brother's iOS SDK. Brother's Android SDK is not in this app, so this speaks the printer's own
 * raster language over its raw print port (9100), the same bytes Brother's QL raster reference and the
 * open-source brother_ql tool send.
 *
 * The label arrives as a one-page PDF (expo-print renders the kiosk's label picture into it); Android's
 * PdfRenderer turns it into pixels here.
 */
class ChurpayLabelPrinterModule(reactContext: ReactApplicationContext) : ReactContextBaseJavaModule(reactContext) {

  override fun getName() = "ChurpayLabelPrinter"

  private val worker = Executors.newSingleThreadExecutor()

  /** Looks for Brother printers on this tablet's network: anything with the print port open whose web page says Brother. */
  @ReactMethod
  fun findPrinters(timeoutMs: Double, promise: Promise) {
    worker.execute {
      try {
        val found = Arguments.createArray()
        for (printer in scanForPrinters(timeoutMs.toInt().coerceIn(150, 2000))) {
          found.pushMap(Arguments.createMap().apply {
            putString("ip", printer.ip)
            putString("model", printer.model)
            putString("name", printer.name)
          })
        }
        promise.resolve(found)
      } catch (err: Exception) {
        promise.reject("FIND_FAILED", "Could not search this network for printers.", err)
      }
    }
  }

  /** True when the printer's print port answers. */
  @ReactMethod
  fun ping(ip: String, promise: Promise) {
    worker.execute { promise.resolve(portOpen(ip, 2500)) }
  }

  /** Prints page 1 of the PDF at [pdfUri] on a 62 x 29 mm die-cut label (DK-11209). */
  @ReactMethod
  fun printPdf(ip: String, pdfUri: String, promise: Promise) {
    worker.execute {
      try {
        val bitmap = renderLabel(pdfUri)
        val job = QlRaster.dieCut62x29(bitmap)
        bitmap.recycle()
        Socket().use { socket ->
          socket.connect(InetSocketAddress(ip, PRINT_PORT), 4000)
          socket.soTimeout = 10000
          socket.getOutputStream().apply {
            write(job)
            flush()
          }
          // Give the printer a moment to take the whole job before the connection closes.
          Thread.sleep(400)
        }
        promise.resolve(true)
      } catch (err: java.net.SocketTimeoutException) {
        promise.reject("PRINTER_TIMEOUT", "The label printer did not answer. Check it is on and on the same Wi-Fi.", err)
      } catch (err: java.io.IOException) {
        promise.reject("PRINTER_UNREACHABLE", "Could not reach the label printer at $ip. Check it is on and on the same Wi-Fi.", err)
      } catch (err: Exception) {
        promise.reject("PRINT_FAILED", "Could not print the label.", err)
      }
    }
  }

  private fun renderLabel(pdfUri: String): Bitmap {
    val path = Uri.parse(pdfUri).path ?: pdfUri
    ParcelFileDescriptor.open(File(path), ParcelFileDescriptor.MODE_READ_ONLY).use { fd ->
      PdfRenderer(fd).use { renderer ->
        renderer.openPage(0).use { page ->
          val bitmap = Bitmap.createBitmap(QlRaster.LABEL_DOTS_WIDE, QlRaster.LABEL_DOTS_TALL, Bitmap.Config.ARGB_8888)
          bitmap.eraseColor(Color.WHITE)
          // Fit the page inside the printable area without stretching, centred.
          val scale = minOf(bitmap.width / page.width.toFloat(), bitmap.height / page.height.toFloat())
          val matrix = Matrix().apply {
            setScale(scale, scale)
            postTranslate((bitmap.width - page.width * scale) / 2f, (bitmap.height - page.height * scale) / 2f)
          }
          page.render(bitmap, null, matrix, PdfRenderer.Page.RENDER_MODE_FOR_PRINT)
          return bitmap
        }
      }
    }
  }

  private data class FoundPrinter(val ip: String, val model: String, val name: String)

  private fun scanForPrinters(timeoutMs: Int): List<FoundPrinter> {
    val prefixes = localIpv4Addresses().map { it.substring(0, it.lastIndexOf('.') + 1) }.distinct()
    if (prefixes.isEmpty()) return emptyList()
    val pool = Executors.newFixedThreadPool(48)
    try {
      val tasks = prefixes.flatMap { prefix ->
        (1..254).map { host -> Callable { "$prefix$host".takeIf { portOpen(it, timeoutMs) } } }
      }
      val open = pool.invokeAll(tasks, 20, TimeUnit.SECONDS).mapNotNull { runCatching { it.get() }.getOrNull() }
      return open.mapNotNull { ip ->
        val title = webPageTitle(ip)
        // Only Brother printers understand the label bytes we send; anything else would print gibberish.
        if (!title.contains("Brother", ignoreCase = true) && !MODEL.containsMatchIn(title)) return@mapNotNull null
        val model = MODEL.find(title)?.value ?: "QL"
        FoundPrinter(ip, model, "Brother $model")
      }
    } finally {
      pool.shutdownNow()
    }
  }

  private fun localIpv4Addresses(): List<String> =
    NetworkInterface.getNetworkInterfaces().toList()
      .filter { it.isUp && !it.isLoopback }
      .flatMap { it.inetAddresses.toList() }
      .filterIsInstance<Inet4Address>()
      .filter { it.isSiteLocalAddress }
      .mapNotNull { it.hostAddress }

  private fun portOpen(ip: String, timeoutMs: Int): Boolean =
    try {
      Socket().use { it.connect(InetSocketAddress(ip, PRINT_PORT), timeoutMs) }
      true
    } catch (_: Exception) {
      false
    }

  /** Reads the printer's web page title over a plain socket (Android blocks cleartext HTTP clients). */
  private fun webPageTitle(ip: String): String =
    try {
      Socket().use { socket ->
        socket.connect(InetSocketAddress(ip, 80), 1500)
        socket.soTimeout = 2000
        socket.getOutputStream().write("GET / HTTP/1.0\r\nHost: $ip\r\n\r\n".toByteArray())
        val buffer = ByteArrayOutputStream()
        val chunk = ByteArray(4096)
        val input = socket.getInputStream()
        while (buffer.size() < 32768) {
          val n = try { input.read(chunk) } catch (_: Exception) { -1 }
          if (n <= 0) break
          buffer.write(chunk, 0, n)
        }
        val html = buffer.toString("ISO-8859-1")
        TITLE.find(html)?.groupValues?.get(1)?.trim() ?: if (html.contains("Brother", ignoreCase = true)) "Brother" else ""
      }
    } catch (_: Exception) {
      ""
    }

  companion object {
    private const val PRINT_PORT = 9100
    private val MODEL = Regex("QL-?\\d{3,4}[A-Z]*", RegexOption.IGNORE_CASE)
    private val TITLE = Regex("<title>([^<]*)</title>", RegexOption.IGNORE_CASE)
  }
}

/** Brother QL raster job for a 62 x 29 mm die-cut label (DK-11209) on QL-800/810W/820NWB-class printers. */
object QlRaster {
  const val LABEL_DOTS_WIDE = 696
  const val LABEL_DOTS_TALL = 271
  private const val HEAD_DOTS = 720
  private const val RIGHT_MARGIN_DOTS = 12
  private const val BYTES_PER_ROW = HEAD_DOTS / 8

  fun dieCut62x29(bitmap: Bitmap): ByteArray {
    require(bitmap.width == LABEL_DOTS_WIDE && bitmap.height == LABEL_DOTS_TALL) { "Label picture has the wrong size" }
    val out = ByteArrayOutputStream()
    out.write(ByteArray(200))                                  // invalidate
    out.write(bytes(0x1B, 0x40))                               // ESC @ initialise
    out.write(bytes(0x1B, 0x69, 0x61, 0x01))                   // ESC i a: raster mode
    out.write(bytes(0x1B, 0x69, 0x7A, 0xCE, 0x0B, 62, 29))     // ESC i z: die-cut, 62 x 29 mm, high quality
    out.write(littleEndian32(LABEL_DOTS_TALL))                 //   raster lines
    out.write(bytes(0x00, 0x00))                               //   first page
    out.write(bytes(0x1B, 0x69, 0x4D, 0x40))                   // ESC i M: auto cut
    out.write(bytes(0x1B, 0x69, 0x41, 0x01))                   // ESC i A: cut every label
    out.write(bytes(0x1B, 0x69, 0x4B, 0x08))                   // ESC i K: cut at end
    out.write(bytes(0x1B, 0x69, 0x64, 0x00, 0x00))             // ESC i d: no feed margin on die-cut
    val pixels = IntArray(LABEL_DOTS_WIDE)
    for (y in 0 until LABEL_DOTS_TALL) {
      bitmap.getPixels(pixels, 0, LABEL_DOTS_WIDE, 0, y, LABEL_DOTS_WIDE, 1)
      val row = ByteArray(BYTES_PER_ROW)
      for (x in 0 until LABEL_DOTS_WIDE) {
        if (!isDark(pixels[x])) continue
        // The label sits RIGHT_MARGIN_DOTS in from the head's edge, and the head prints mirrored.
        val dot = HEAD_DOTS - 1 - (HEAD_DOTS - LABEL_DOTS_WIDE - RIGHT_MARGIN_DOTS + x)
        row[dot / 8] = (row[dot / 8].toInt() or (0x80 ushr (dot % 8))).toByte()
      }
      out.write(bytes(0x67, 0x00, BYTES_PER_ROW))              // g: one raster line, uncompressed
      out.write(row)
    }
    out.write(0x1A)                                            // print, last page
    return out.toByteArray()
  }

  /**
   * Same grey and cut-off as brother_ql's default (threshold 70%), checked byte for byte against it: light
   * tints stay white, text and the teal pickup code print black.
   */
  private fun isDark(argb: Int): Boolean {
    if (Color.alpha(argb) < 128) return false
    val luma = (Color.red(argb) * 19595 + Color.green(argb) * 38470 + Color.blue(argb) * 7471 + 0x8000) shr 16
    return luma <= 179
  }

  private fun bytes(vararg values: Int) = ByteArray(values.size) { values[it].toByte() }

  private fun littleEndian32(value: Int) =
    bytes(value and 0xFF, (value shr 8) and 0xFF, (value shr 16) and 0xFF, (value shr 24) and 0xFF)
}
