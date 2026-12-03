import AppKit

struct SyncState: Decodable {
    var status: String
    var folder: String?
    var log: String?
    var paused: Bool?
    var connected: Bool?
    var issueCount: Int?
    var canToggle: Bool?
    var canStart: Bool?

    var symbol: String {
        if (issueCount ?? 0) > 0 { return "exclamationmark.icloud" }
        if paused == true { return "pause.circle" }
        if connected == false || paused == nil { return "icloud.slash" }
        return "arrow.triangle.2.circlepath"
    }
}

final class MenuController: NSObject, NSApplicationDelegate, NSMenuDelegate {
    private var item: NSStatusItem!
    private let menu = NSMenu()
    private let status = NSMenuItem()
    private let issues = NSMenuItem()
    private let toggle = NSMenuItem()
    private let folder = NSMenuItem()
    private let log = NSMenuItem()
    private var state = SyncState(status: "Checking sync status…")
    private var busy = false
    private var pendingAction: String?
    private var timer: Timer?

    func applicationDidFinishLaunching(_ notification: Notification) {
        item = NSStatusBar.system.statusItem(withLength: NSStatusItem.squareLength)
        menu.delegate = self
        menu.autoenablesItems = false
        menu.addItem(status)
        menu.addItem(issues)
        menu.addItem(.separator())
        add(folder, "Open Dropbox Folder", #selector(openFolder))
        add(toggle, "Pause Sync", #selector(toggleSync))
        add(log, "Open Sync Log", #selector(openLog))
        menu.addItem(.separator())
        add(NSMenuItem(), "Quit Menu Bar", #selector(quit))
        item.menu = menu
        render()
        request("status")
        let refreshTimer = Timer(timeInterval: 30, repeats: true) { [weak self] _ in
            self?.request("status")
        }
        refreshTimer.tolerance = 5
        RunLoop.main.add(refreshTimer, forMode: .common)
        timer = refreshTimer
    }

    private func add(_ entry: NSMenuItem, _ title: String, _ action: Selector) {
        entry.title = title
        entry.action = action
        entry.target = self
        menu.addItem(entry)
    }

    func menuWillOpen(_ menu: NSMenu) { request("status") }

    private func render() {
        status.title = String(state.status.prefix(84))
        status.toolTip = state.status
        status.isEnabled = false
        let count = state.issueCount ?? 0
        issues.title = "\(count) sync issue" + (count == 1 ? "" : "s")
        issues.isHidden = count == 0
        issues.isEnabled = false
        if state.canStart == true {
            toggle.title = "Start Sync Service"
        } else {
            toggle.title = state.paused == true ? "Resume Sync" : "Pause Sync"
        }
        toggle.isEnabled = !busy && (state.canToggle == true || state.canStart == true)
        folder.isEnabled = !(state.folder ?? "").isEmpty
        log.isEnabled = !(state.log ?? "").isEmpty
        let description = "Maestral2 — " + state.status
        let image = NSImage(systemSymbolName: state.symbol, accessibilityDescription: description)
        image?.isTemplate = true
        item.button?.image = image
        item.button?.toolTip = description
        item.button?.setAccessibilityLabel(description)
    }

    private func request(_ action: String) {
        if busy {
            if action != "status" {
                pendingAction = action
                toggle.isEnabled = false
            }
            return
        }
        guard let python = Bundle.main.object(forInfoDictionaryKey: "MaestralPython") as? String,
              let bridge = Bundle.main.url(forResource: "bridge", withExtension: "py") else {
            state = SyncState(status: "Menu installation incomplete")
            render()
            return
        }
        busy = true
        if action != "status" { render() }
        DispatchQueue.global(qos: .utility).async {
            let process = Process()
            let output = Pipe()
            process.executableURL = URL(fileURLWithPath: python)
            process.arguments = ["-I", bridge.path, action]
            process.standardOutput = output
            process.standardError = FileHandle.standardError
            let next: SyncState
            do {
                try process.run()
                // Bound the entire request, including Python startup and local IPC.
                let timeout = DispatchWorkItem {
                    if process.isRunning { process.terminate() }
                }
                DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + 45, execute: timeout)
                defer { timeout.cancel() }
                let data = output.fileHandleForReading.readDataToEndOfFile()
                process.waitUntilExit()
                guard process.terminationStatus == 0 else {
                    throw NSError(domain: "MaestralMenu", code: Int(process.terminationStatus))
                }
                next = try JSONDecoder().decode(SyncState.self, from: data)
            } catch {
                next = SyncState(status: "Couldn’t read sync status")
            }
            DispatchQueue.main.async {
                self.busy = false
                self.state = next
                self.render()
                if let pending = self.pendingAction {
                    self.pendingAction = nil
                    self.request(pending)
                }
            }
        }
    }

    @objc private func toggleSync() {
        if state.canStart == true {
            request("start")
        } else {
            request(state.paused == true ? "resume" : "pause")
        }
    }
    @objc private func openFolder() { open(state.folder) }
    @objc private func openLog() { open(state.log) }
    @objc private func quit() { NSApp.terminate(nil) }

    private func open(_ path: String?) {
        guard let path, !path.isEmpty else { return }
        NSWorkspace.shared.open(URL(fileURLWithPath: path))
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.accessory)
let controller = MenuController()
app.delegate = controller
app.run()
