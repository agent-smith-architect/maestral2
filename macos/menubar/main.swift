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
    var paused: Bool?
    var connected: Bool?
    var idle: Bool?
    var usage: String?
    var recent: [RecentChange]?
    var issues: [SyncIssue]?
    var issueCount: Int?
    var canToggle: Bool?
    var canStart: Bool?

    var symbol: String {
        if (issueCount ?? 0) > 0 { return "exclamationmark.triangle" }
        if starting == true { return "clock" }
        if paused == true { return "pause.circle" }
        if connected == false || paused == nil { return "icloud.slash" }
        if idle == true { return "checkmark.circle" }
        return "arrow.triangle.2.circlepath"
    }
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
    private var state = SyncState(status: "Checking sync status…")
    private var busy = false
    private var pendingAction: String?
    private var timer: Timer?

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
        render()
        request("status")
        let refreshTimer = Timer(timeInterval: 30, repeats: true) { [weak self] _ in
            self?.request("status")
        }
        refreshTimer.tolerance = 5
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
        guard let details = state.issues, !details.isEmpty else { return }
        let alert = NSAlert()
        let count = state.issueCount ?? 0
        alert.messageText = count > details.count ? "Showing \(details.count) of \(count) sync issues" : issues.title
        alert.informativeText = details.map { issue in
            [issue.path, issue.title, issue.message].compactMap { $0 }.joined(separator: "\n")
        }.joined(separator: "\n\n")
        alert.addButton(withTitle: "OK")
        if log.isEnabled { alert.addButton(withTitle: "Open Sync Log") }
        NSApp.activate(ignoringOtherApps: true)
        if alert.runModal() == .alertSecondButtonReturn { openLog() }
    }

    private func render() {
        status.title = String(state.status.prefix(84))
        let title = NSTextField(labelWithString: status.title)
        title.font = .systemFont(ofSize: NSFont.systemFontSize, weight: .semibold)
        title.lineBreakMode = .byTruncatingTail
        title.toolTip = state.status
        let usage = NSTextField(labelWithString: state.usage ?? "")
        usage.font = .systemFont(ofSize: NSFont.smallSystemFontSize)
        usage.textColor = .secondaryLabelColor
        usage.isHidden = usage.stringValue.isEmpty
        let labels = NSStackView(views: [title, usage])
        labels.orientation = .vertical
        labels.alignment = .leading
        labels.spacing = 2
        let icon = NSImageView()
        icon.image = NSImage(systemSymbolName: state.symbol, accessibilityDescription: nil)
        icon.contentTintColor = (state.issueCount ?? 0) > 0 ? .systemOrange : .controlAccentColor
        let header = NSStackView(views: [icon, labels])
        header.edgeInsets = NSEdgeInsets(top: 7, left: 16, bottom: 5, right: 16)
        header.setFrameSize(NSSize(width: min(340, header.fittingSize.width), height: header.fittingSize.height))
        status.view = header
        if let changes = state.recent { renderRecent(changes) }
        recent.isHidden = state.folder?.isEmpty != false || recent.submenu == nil
        let count = state.issueCount ?? 0
        issues.title = "\(count) sync issue" + (count == 1 ? "" : "s")
        issues.isHidden = count == 0
        issues.isEnabled = state.issues?.isEmpty == false
        toggle.isHidden = state.starting == true
        if state.canStart == true {
            toggle.title = "Start Sync Service"
        } else {
            toggle.title = state.paused == true ? "Resume Sync" : "Pause Sync"
        }
        let toggleSymbol = state.canStart == true || state.paused == true ? "play.circle" : "pause.circle"
        toggle.image = NSImage(systemSymbolName: toggleSymbol, accessibilityDescription: nil)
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
            if action == "details" {
                if pendingAction == nil { pendingAction = action }
            } else if action != "status" {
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
        if action != "status" && action != "details" { render() }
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
                let previous = self.state
                self.state = next
                if next.folder == previous.folder && next.recent == nil && next.paused != nil {
                    if next.issueCount == previous.issueCount { self.state.issues = previous.issues }
                } else if next.recent == nil {
                    self.recent.submenu = nil
                    self.recent.isEnabled = false
                }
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
