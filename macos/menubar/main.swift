import AppKit

struct RecentChange: Decodable {
    let path: String
    let change: String
    let direction: String
    let time: TimeInterval
}

struct SyncIssue: Decodable {
    let path: String?
    let title: String
    let message: String
}

struct SyncState: Decodable {
    var status: String
    var folder: String?
    var log: String?
    var starting: Bool?
    var pausing: Bool?
    var paused: Bool?
    var connected: Bool?
    var idle: Bool?
    var usage: String?
    var recent: [RecentChange]?
    var issues: [SyncIssue]?
    var issueCount: Int?
    var canToggle: Bool?
    var canStart: Bool?
    var errorDetail: String?

    var inTransition: Bool { starting == true || pausing == true }

    // Checking the log timestamp is cheaper than starting Python. Only use
    // it as a hint between live checks. Opening the menu always asks the daemon.
    func canDeferPoll(since lastRequest: Date, now: Date = Date()) -> Bool {
        let age = now.timeIntervalSince(lastRequest)
        guard idle == true, connected == true, paused == false, !inTransition,
              issueCount == 0, errorDetail == nil, age >= 0, age < 120,
              let log, !log.isEmpty,
              let attrs = try? FileManager.default.attributesOfItem(atPath: log),
              let modified = attrs[.modificationDate] as? Date else { return false }
        return modified < lastRequest
    }

    var symbol: String {
        if errorDetail != nil || (issueCount ?? 0) > 0 { return "exclamationmark.triangle" }
        if inTransition { return "clock" }
        if paused == true { return "pause.circle" }
        if connected == false || paused == nil { return "icloud.slash" }
        if idle == true { return "checkmark.circle" }
        return "arrow.triangle.2.circlepath"
    }
}

private let reinstall = """
From the Maestral2 checkout, use the Python environment where you installed Maestral2 and run

python macos/menubar/install.py --login
"""

private func readBridge(_ action: String, bundle: Bundle = .main) -> SyncState {
    guard let python = bundle.object(forInfoDictionaryKey: "MaestralPython") as? String,
          let bridge = bundle.url(forResource: "bridge", withExtension: "py") else {
        return SyncState(status: "Menu installation incomplete", errorDetail: reinstall)
    }
    guard FileManager.default.isExecutableFile(atPath: python) else {
        return SyncState(status: "Python environment unavailable", errorDetail: python + "\n\n" + reinstall)
    }
    let process = Process()
    let output = Pipe()
    process.executableURL = URL(fileURLWithPath: python)
    process.arguments = ["-I", bridge.path, action]
    // Drain both streams together so a verbose failing helper cannot block on stderr.
    process.standardOutput = output
    process.standardError = output
    do {
        try process.run()
    } catch {
        return SyncState(status: "Couldn’t launch menu helper", errorDetail: error.localizedDescription + "\n\n" + reinstall)
    }
    let timeout = DispatchWorkItem {
        if process.isRunning { process.terminate() }
    }
    DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + 45, execute: timeout)
    defer { timeout.cancel() }
    let data = output.fileHandleForReading.readDataToEndOfFile()
    process.waitUntilExit()
    if process.terminationReason == .uncaughtSignal && process.terminationStatus == SIGTERM {
        return SyncState(status: "Sync service didn’t respond", errorDetail: "Check the sync log, then reopen the menu to refresh.")
    }
    // The bridge emits one JSON line. Ignore incidental Python warnings.
    let lines = String(decoding: data, as: UTF8.self).split(separator: "\n")
    if process.terminationStatus == 0, let line = lines.last(where: { $0.hasPrefix("{") }),
       let value = try? JSONDecoder().decode(SyncState.self, from: Data(line.utf8)) {
        return value
    }
    let reason = lines.last.map { String($0.suffix(400)) } ?? "No response from the menu helper."
    return SyncState(status: "Couldn’t read sync status", errorDetail: reason + "\n\n" + reinstall)
}

final class MenuController: NSObject, NSApplicationDelegate, NSMenuDelegate {
    private var item: NSStatusItem!
    private let menu = NSMenu()
    private let status = NSMenuItem()
    private let issues = NSMenuItem()
    private let recent = NSMenuItem()
    private let toggle = NSMenuItem()
    private let folder = NSMenuItem()
    private let log = NSMenuItem()
    private var state = SyncState(status: "Checking sync status…", starting: true)
    private var transition: String?
    private var busy = false
    private var pendingAction: String?
    private var timer: Timer?
    private var displaysAsleep = false
    private var lastRequest = Date.distantPast

    func applicationDidFinishLaunching(_ notification: Notification) {
        item = NSStatusBar.system.statusItem(withLength: NSStatusItem.squareLength)
        menu.delegate = self
        menu.autoenablesItems = false
        menu.addItem(status)
        add(issues, "", "exclamationmark.triangle", #selector(showIssues))
        menu.addItem(.separator())
        add(folder, "Open Dropbox Folder", "folder", #selector(openFolder))
        add(recent, "Recent Changes", "clock.arrow.circlepath", nil)
        add(toggle, "Pause Sync", "pause.circle", #selector(toggleSync))
        menu.addItem(.separator())
        add(log, "Open Sync Log", "doc.text", #selector(openLog))
        add(NSMenuItem(), "Quit Menu Bar", "power", #selector(quit))
        item.menu = menu
        let workspace = NSWorkspace.shared.notificationCenter
        workspace.addObserver(self, selector: #selector(displaysDidSleep),
                              name: NSWorkspace.screensDidSleepNotification, object: nil)
        workspace.addObserver(self, selector: #selector(displaysDidWake),
                              name: NSWorkspace.screensDidWakeNotification, object: nil)
        render()
        request("status")
    }

    @objc private func displaysDidSleep(_ notification: Notification) {
        displaysAsleep = true
        timer?.invalidate()
    }

    @objc private func displaysDidWake(_ notification: Notification) {
        displaysAsleep = false
        request("status")
    }

    private func scheduleRefresh(soon: Bool = false) {
        timer?.invalidate()
        // A request can finish after the displays have gone to sleep.
        guard !displaysAsleep else { return }
        let checking = soon || state.inTransition
        let refreshTimer = Timer(timeInterval: checking ? 3 : 30, repeats: false) { [weak self] _ in
            guard let self else { return }
            if !checking && self.state.canDeferPoll(since: self.lastRequest) {
                self.scheduleRefresh()
            } else {
                self.request("status")
            }
        }
        refreshTimer.tolerance = checking ? 0.5 : 5
        RunLoop.main.add(refreshTimer, forMode: .common)
        timer = refreshTimer
    }

    private func add(_ entry: NSMenuItem, _ title: String, _ symbol: String, _ action: Selector?) {
        entry.image = NSImage(systemSymbolName: symbol, accessibilityDescription: nil)
        entry.title = title
        entry.action = action
        entry.target = self
        menu.addItem(entry)
    }

    func menuWillOpen(_ menu: NSMenu) { request("details") }

    private func renderRecent(_ changes: [RecentChange]) {
        let submenu = NSMenu()
        submenu.autoenablesItems = false
        for change in changes {
            let path = change.path
            let name = (path as NSString).lastPathComponent
            let entry = NSMenuItem(title: name, action: #selector(revealChange(_:)), keyEquivalent: "")
            entry.target = self
            entry.toolTip = path
            let when = Date(timeIntervalSince1970: change.time)
            let source = change.direction == "up" ? "This Mac" : "Dropbox"
            let timestamp = when.formatted(date: .abbreviated, time: .shortened)
            let caption = "\(change.change.capitalized) · \(source) · \(timestamp)"
            if #available(macOS 14.4, *) {
                entry.subtitle = caption
            } else {
                entry.toolTip = path + "\n" + caption
            }
            let symbol = change.change == "removed" ? "trash" : (change.direction == "up" ? "arrow.up" : "arrow.down")
            entry.image = NSImage(systemSymbolName: symbol, accessibilityDescription: nil)
            entry.isEnabled = false
            if change.change != "removed", let folder = state.folder, !folder.isEmpty,
               !path.split(separator: "/").contains("..") {
                // Rebuild the path from the current root after a Dropbox folder move.
                let url = URL(fileURLWithPath: folder).appendingPathComponent(path)
                entry.representedObject = url
                entry.isEnabled = FileManager.default.fileExists(atPath: url.path)
            }
            submenu.addItem(entry)
        }
        recent.submenu = submenu
        recent.isEnabled = !changes.isEmpty
    }

    @objc private func revealChange(_ sender: NSMenuItem) {
        guard let url = sender.representedObject as? URL else { return }
        NSWorkspace.shared.activateFileViewerSelecting([url])
    }

    @objc private func showIssues() {
        let alert = NSAlert()
        if let error = state.errorDetail {
            alert.messageText = state.status
            alert.informativeText = error
        } else {
            guard let details = state.issues, !details.isEmpty else { return }
            let count = state.issueCount ?? 0
            alert.messageText = count > details.count ? "Showing \(details.count) of \(count) sync issues" : issues.title
            alert.informativeText = details.map { issue in
                [issue.path, issue.title, issue.message].compactMap { $0 }.joined(separator: "\n")
            }.joined(separator: "\n\n")
        }
        alert.addButton(withTitle: "OK")
        if log.isEnabled { alert.addButton(withTitle: "Open Sync Log") }
        NSApp.activate(ignoringOtherApps: true)
        if alert.runModal() == .alertSecondButtonReturn { openLog() }
    }

    private func render() {
        let message = transition ?? state.status
        let symbol = transition == nil ? state.symbol : "clock"
        let hasError = state.errorDetail != nil
        status.title = String(message.prefix(84))
        let title = NSTextField(labelWithString: status.title)
        title.font = .systemFont(ofSize: NSFont.systemFontSize, weight: .semibold)
        title.lineBreakMode = .byTruncatingTail
        title.toolTip = message
        let usage = NSTextField(labelWithString: state.usage ?? "")
        usage.font = .systemFont(ofSize: NSFont.smallSystemFontSize)
        usage.textColor = .secondaryLabelColor
        usage.isHidden = usage.stringValue.isEmpty
        let labels = NSStackView(views: [title, usage])
        labels.orientation = .vertical
        labels.alignment = .leading
        labels.spacing = 2
        let icon = NSImageView()
        icon.image = NSImage(systemSymbolName: symbol, accessibilityDescription: nil)
        icon.contentTintColor = hasError || (state.issueCount ?? 0) > 0 ? .systemOrange : .controlAccentColor
        let header = NSStackView(views: [icon, labels])
        header.edgeInsets = NSEdgeInsets(top: 7, left: 16, bottom: 5, right: 16)
        header.setFrameSize(NSSize(width: min(340, header.fittingSize.width), height: header.fittingSize.height))
        status.view = header
        if let changes = state.recent { renderRecent(changes) }
        recent.isHidden = state.folder?.isEmpty != false || recent.submenu == nil
        let count = state.issueCount ?? 0
        issues.title = hasError ? "Show Details…" : "\(count) sync issue" + (count == 1 ? "" : "s")
        issues.isHidden = !hasError && count == 0
        issues.isEnabled = hasError || state.issues?.isEmpty == false
        toggle.isHidden = state.inTransition || (state.canStart != true && state.canToggle != true)
        if state.canStart == true {
            toggle.title = "Start Sync Service"
        } else {
            toggle.title = state.paused == true ? "Resume Sync" : "Pause Sync"
        }
        let toggleSymbol = state.canStart == true || state.paused == true ? "play.circle" : "pause.circle"
        toggle.image = NSImage(systemSymbolName: toggleSymbol, accessibilityDescription: nil)
        toggle.isEnabled = transition == nil && (state.canToggle == true || state.canStart == true)
        folder.isEnabled = !(state.folder ?? "").isEmpty
        log.isEnabled = !(state.log ?? "").isEmpty
        let description = "Maestral2 — " + message
        let image = NSImage(systemSymbolName: symbol, accessibilityDescription: description)
        image?.isTemplate = true
        item.button?.image = image
        item.button?.toolTip = description
        item.button?.setAccessibilityLabel(description)
    }

    private func request(_ action: String) {
        let progress = ["start": "Starting sync service…", "pause": "Pausing sync…", "resume": "Resuming sync…"]
        if let message = progress[action] {
            transition = message
            render()
        }
        if busy {
            if (action == "details" && pendingAction == nil) || progress[action] != nil {
                pendingAction = action
            }
            return
        }
        busy = true
        lastRequest = Date()
        DispatchQueue.global(qos: .utility).async {
            let next = readBridge(action)
            DispatchQueue.main.async {
                self.busy = false
                if progress[action] != nil { self.transition = nil }
                self.apply(next)
                // The menu closes on click. A refresh could hide the failure before
                // the user reopens it. Keep background polls silent.
                if progress[action] != nil && next.errorDetail != nil { self.showIssues() }
                if let pending = self.pendingAction {
                    self.pendingAction = nil
                    self.request(pending)
                } else {
                    self.scheduleRefresh(soon: progress[action] != nil)
                }
            }
        }
    }

    private func apply(_ next: SyncState) {
        let previous = state
        state = next
        if next.errorDetail != nil {
            // A failed helper cannot tell us that local paths have changed.
            state.folder = previous.folder
            state.log = next.log ?? previous.log
            if state.log == nil {
                let path = NSHomeDirectory() + "/Library/Logs/maestral/maestral.log"
                if FileManager.default.fileExists(atPath: path) { state.log = path }
            }
        }
        if next.folder == previous.folder && next.recent == nil && next.paused != nil {
            if next.issueCount == previous.issueCount { state.issues = previous.issues }
        } else if next.recent == nil {
            recent.submenu = nil
            recent.isEnabled = false
        }
        render()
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
