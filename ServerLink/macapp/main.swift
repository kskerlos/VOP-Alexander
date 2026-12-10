// SOLREX Link · web window for one vessel (macOS).
//
// Opens the vessel server's dashboard in a window of its own, with no address bar. Nothing is
// reached by URL from outside: the app starts `ssh -N -L` to the vessel, and that ssh session
// travels through SOLREX Link over MQTT (the ProxyCommand of the vessel's Host in ~/.ssh/config).
// The page is then loaded from 127.0.0.1 on this Mac. Quit the app and the link closes.
//
// Built by tools/make-mac-app.sh, which fills in the four values below.
import Cocoa
import WebKit

let sshHost = "@HOST@"
let localPort = @LOCAL@
let remotePort = @REMOTE@
let windowTitle = "@TITLE@"

final class AppDelegate: NSObject, NSApplicationDelegate, WKNavigationDelegate, WKUIDelegate {
    var window: NSWindow!
    var web: WKWebView!
    var ssh: Process?
    var credential: URLCredential?
    var waiting: Timer?
    var quitting = false
    var tries = 0
    let home = URL(string: "http://127.0.0.1:\(localPort)/")!

    func applicationDidFinishLaunching(_ notification: Notification) {
        web = WKWebView(frame: .zero, configuration: WKWebViewConfiguration())
        web.navigationDelegate = self
        web.uiDelegate = self
        window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 1440, height: 900),
                          styleMask: [.titled, .closable, .miniaturizable, .resizable], backing: .buffered, defer: false)
        window.title = windowTitle
        window.center()
        window.setFrameAutosaveName("SolrexLinkWeb-" + sshHost)
        window.contentView = web
        window.makeKeyAndOrderFront(nil)
        buildMenu()
        NSApp.activate(ignoringOtherApps: true)
        start()
    }

    func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool { return true }

    func applicationWillTerminate(_ notification: Notification) {
        quitting = true
        ssh?.terminate()
    }

    // --- menu: Quit, the Edit commands (copy and paste do not work in a web view without them), Reload
    func buildMenu() {
        let main = NSMenu()
        let appItem = NSMenuItem(); main.addItem(appItem)
        let appMenu = NSMenu()
        appMenu.addItem(withTitle: "Quit " + windowTitle, action: #selector(NSApplication.terminate(_:)), keyEquivalent: "q")
        appItem.submenu = appMenu
        let editItem = NSMenuItem(); main.addItem(editItem)
        let edit = NSMenu(title: "Edit")
        edit.addItem(withTitle: "Undo", action: Selector(("undo:")), keyEquivalent: "z")
        edit.addItem(withTitle: "Cut", action: #selector(NSText.cut(_:)), keyEquivalent: "x")
        edit.addItem(withTitle: "Copy", action: #selector(NSText.copy(_:)), keyEquivalent: "c")
        edit.addItem(withTitle: "Paste", action: #selector(NSText.paste(_:)), keyEquivalent: "v")
        edit.addItem(withTitle: "Select All", action: #selector(NSText.selectAll(_:)), keyEquivalent: "a")
        editItem.submenu = edit
        let viewItem = NSMenuItem(); main.addItem(viewItem)
        let view = NSMenu(title: "View")
        let reload = NSMenuItem(title: "Reload", action: #selector(reloadPage), keyEquivalent: "r"); reload.target = self
        let again = NSMenuItem(title: "Connect Again", action: #selector(connectAgain), keyEquivalent: "k"); again.target = self
        let back = NSMenuItem(title: "Back", action: #selector(goBack), keyEquivalent: "["); back.target = self
        view.addItem(reload); view.addItem(back); view.addItem(again)
        viewItem.submenu = view
        NSApp.mainMenu = main
    }

    @objc func reloadPage() { if web.url?.host == "127.0.0.1" { web.reload() } else { start() } }
    @objc func goBack() { web.goBack() }
    @objc func connectAgain() { ssh?.terminate(); ssh = nil; perform(#selector(startAgain), with: nil, afterDelay: 1.0) }
    @objc func startAgain() { start() }

    // --- the link
    func show(_ headline: String, _ detail: String = "", busy: Bool = false) {
        let safe = detail.replacingOccurrences(of: "&", with: "&amp;").replacingOccurrences(of: "<", with: "&lt;")
        let hint = busy ? "" : "<p class=h>View › Connect Again (⌘K) tries once more.</p>"
        let html = """
        <html><body style="margin:0;background:#0b1420;color:#e6edf5;font:15px -apple-system;display:flex;align-items:center;justify-content:center;height:100vh">
        <div style="max-width:720px;padding:30px"><div style="font-size:20px;font-weight:650">\(headline)</div>
        <pre style="color:#8fa3ba;white-space:pre-wrap;font:13px ui-monospace,Menlo,monospace;margin-top:14px">\(safe)</pre>
        <style>.h{color:#8fa3ba;font-size:13px}</style>\(hint)</div></body></html>
        """
        web.loadHTMLString(html, baseURL: nil)
    }

    func portOpen() -> Bool {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        if fd < 0 { return false }
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = in_port_t(localPort).bigEndian
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        let result = withUnsafePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { Darwin.connect(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size)) }
        }
        Darwin.close(fd)
        return result == 0
    }

    func start() {
        waiting?.invalidate()
        if portOpen() { web.load(URLRequest(url: home)); return }      // a link is already open on this Mac
        show("Connecting to \(windowTitle) through MQTT…", "ssh \(sshHost)  ·  port \(remotePort) of the server", busy: true)
        let process = Process()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/ssh")
        process.arguments = ["-N", "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=20", "-o", "ServerAliveCountMax=3",
                             "-L", "127.0.0.1:\(localPort):127.0.0.1:\(remotePort)", sshHost]
        var environment = ProcessInfo.processInfo.environment          // an app started from the Finder has a short PATH: python3 may live elsewhere
        environment["PATH"] = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:" + (environment["PATH"] ?? "")
        process.environment = environment
        let errors = Pipe()
        process.standardError = errors
        process.standardInput = FileHandle.nullDevice
        process.standardOutput = FileHandle.nullDevice
        process.terminationHandler = { [weak self] _ in
            let text = String(data: errors.fileHandleForReading.readDataToEndOfFile(), encoding: .utf8) ?? ""
            DispatchQueue.main.async {
                guard let me = self, !me.quitting, me.ssh === process else { return }
                me.ssh = nil
                me.waiting?.invalidate()
                me.show("Not connected to \(windowTitle)", text.isEmpty ? "The link closed." : text)
            }
        }
        do { try process.run() } catch { show("ssh could not be started", "\(error)"); return }
        ssh = process
        tries = 0
        waiting = Timer.scheduledTimer(timeInterval: 0.5, target: self, selector: #selector(checkPort), userInfo: nil, repeats: true)
    }

    @objc func checkPort() {
        tries += 1
        if ssh == nil { waiting?.invalidate(); return }
        if portOpen() { waiting?.invalidate(); web.load(URLRequest(url: home)) }
        else if tries > 180 { waiting?.invalidate(); ssh?.terminate() }
    }

    // --- the page
    func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!, withError error: Error) {
        if (error as NSError).code == NSURLErrorCancelled { return }
        show("The dashboard did not answer", error.localizedDescription)
    }

    func webView(_ webView: WKWebView, didReceive challenge: URLAuthenticationChallenge,
                 completionHandler: @escaping (URLSession.AuthChallengeDisposition, URLCredential?) -> Void) {
        guard challenge.protectionSpace.authenticationMethod == NSURLAuthenticationMethodHTTPBasic else {
            completionHandler(.performDefaultHandling, nil); return
        }
        if challenge.previousFailureCount == 0, let saved = credential { completionHandler(.useCredential, saved); return }
        let alert = NSAlert()
        alert.messageText = challenge.previousFailureCount == 0 ? "Dashboard password" : "Not accepted. Dashboard password"
        alert.informativeText = "The password of the dashboard on the vessel server. Kept until you quit this app."
        let field = NSSecureTextField(frame: NSRect(x: 0, y: 0, width: 280, height: 24))
        alert.accessoryView = field
        alert.addButton(withTitle: "Sign in")
        alert.addButton(withTitle: "Cancel")
        alert.window.initialFirstResponder = field
        if alert.runModal() == .alertFirstButtonReturn {
            let given = URLCredential(user: "solrex", password: field.stringValue, persistence: .forSession)
            credential = given
            completionHandler(.useCredential, given)
        } else {
            completionHandler(.cancelAuthenticationChallenge, nil)
        }
    }

    // the pages ask "Remove this stream?" with confirm(): a web view shows nothing unless the app does it
    func webView(_ webView: WKWebView, runJavaScriptAlertPanelWithMessage message: String, initiatedByFrame frame: WKFrameInfo, completionHandler: @escaping () -> Void) {
        let alert = NSAlert(); alert.messageText = message; alert.runModal(); completionHandler()
    }

    func webView(_ webView: WKWebView, runJavaScriptConfirmPanelWithMessage message: String, initiatedByFrame frame: WKFrameInfo, completionHandler: @escaping (Bool) -> Void) {
        let alert = NSAlert(); alert.messageText = message
        alert.addButton(withTitle: "OK"); alert.addButton(withTitle: "Cancel")
        completionHandler(alert.runModal() == .alertFirstButtonReturn)
    }

    // a link that wants a new window opens in this one
    func webView(_ webView: WKWebView, createWebViewWith configuration: WKWebViewConfiguration, for navigationAction: WKNavigationAction, windowFeatures: WKWindowFeatures) -> WKWebView? {
        if let url = navigationAction.request.url { webView.load(URLRequest(url: url)) }
        return nil
    }
}

let application = NSApplication.shared
let delegate = AppDelegate()
application.delegate = delegate
application.setActivationPolicy(.regular)
application.run()
