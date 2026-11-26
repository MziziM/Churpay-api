// The picture on a push notification (founder 2026-11-26: "push notification should show also the images, android,
// iphone and hauwei"). An iPhone shows a picture only when the app carries this small extension: iOS hands it the
// notification before showing it, and it fetches the picture and attaches it. The server sends the picture's address
// as richContent.image with mutableContent (churpay-api/src/notifications.js); Expo's push service delivers it as
// body._richContent.image. If anything fails, the notification is shown with its words as before.
import UserNotifications

class NotificationService: UNNotificationServiceExtension {
  var contentHandler: ((UNNotificationContent) -> Void)?
  var bestAttemptContent: UNMutableNotificationContent?

  /// Where the picture's address may sit: Expo's push service (body._richContent.image), or a plain payload.
  static func imageAddress(in userInfo: [AnyHashable: Any]) -> URL? {
    var candidates: [Any?] = []
    if let body = userInfo["body"] as? [String: Any] {
      candidates.append((body["_richContent"] as? [String: Any])?["image"])
      candidates.append(body["imageUrl"])
    }
    candidates.append((userInfo["_richContent"] as? [String: Any])?["image"])
    candidates.append((userInfo["richContent"] as? [String: Any])?["image"])
    candidates.append(userInfo["imageUrl"])
    for candidate in candidates {
      if let text = candidate as? String, text.lowercased().hasPrefix("https://"), let url = URL(string: text) {
        return url
      }
    }
    return nil
  }

  override func didReceive(
    _ request: UNNotificationRequest,
    withContentHandler contentHandler: @escaping (UNNotificationContent) -> Void
  ) {
    self.contentHandler = contentHandler
    bestAttemptContent = (request.content.mutableCopy() as? UNMutableNotificationContent)
    guard let content = bestAttemptContent else {
      contentHandler(request.content)
      return
    }
    guard let url = NotificationService.imageAddress(in: request.content.userInfo) else {
      contentHandler(content)
      return
    }
    let task = URLSession.shared.downloadTask(with: url) { location, response, _ in
      defer { contentHandler(content) }
      guard let location = location else { return }
      // the file needs an extension iOS knows, or the attachment is refused
      let mime = (response as? HTTPURLResponse)?.value(forHTTPHeaderField: "Content-Type")?.lowercased() ?? ""
      let ext = mime.contains("png") ? "png" : mime.contains("gif") ? "gif" : "jpg"
      let target = URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent(UUID().uuidString + "." + ext)
      do {
        try FileManager.default.moveItem(at: location, to: target)
        content.attachments = [try UNNotificationAttachment(identifier: "image", url: target, options: nil)]
      } catch {
        // shown without the picture
      }
    }
    task.resume()
  }

  override func serviceExtensionTimeWillExpire() {
    // iOS is about to stop the extension: show what there is
    if let contentHandler = contentHandler, let content = bestAttemptContent {
      contentHandler(content)
    }
  }
}
