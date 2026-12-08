#============================================================================
# SENG3030 - Project Prototype - Control Panel GUI
#
# TEAM
#   Asim Kara                - akara4314
#   Warren Christopher Bwogi - wbwogi0568
#
# WHAT THIS PROGRAM DOES
#   Provides a Tkinter desktop GUI on top of ControlPanelCore to monitor live
#   MQTT traffic across SENG3030 and dynamically configure what topics our
#   M5Stick-C devices subscribe to.
#
#   - CONNECTION BAR - displays live broker connection status and provides
#     one-click Connect / Disconnect controls.
#
#   - LIVE TOPIC EXPLORER (LEFT PANE) - lists every active topic seen under
#     SENG3030/# along with message counts, payload previews, and seconds
#     since last update. Supports substring filtering and double-clicking a
#     row to copy its topic into the Command Builder.
#
#   - COMMAND BUILDER & DEVICE MIRROR (RIGHT PANE) - lets the user select one
#     or more target devices (via checkboxes), choose or type a topic filter,
#     and send Subscribe, Unsubscribe, or Unsubscribe All commands. A live
#     read-only panel below shows each target device's active subscriptions.
#
#   - EVENT LOG (BOTTOM PANE) - timestamped activity feed showing connection
#     events, outgoing commands, and observed state changes.
#
# TIMING
#   Uses Tkinter's root.after(200, self._refresh) timer (5 Hz) to drain the
#   thread-safe event queue from ControlPanelCore and update widgets without
#   blocking the UI thread.
#============================================================================

import os
import tkinter as tk
from tkinter import ttk, messagebox

from mqtt_core import ControlPanelCore

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


# ControlPanelApp - main Tkinter window and UI controller
class ControlPanelApp:

    #------------------------------------------------------------------------
    # __init__ - initialize backend core, configure window, start poll loop
    #------------------------------------------------------------------------
    def __init__(self, root):
        self.root = root
        self.core = ControlPanelCore()

        root.title("SENG3030 Control Panel - " + self.core.controller)
        root.geometry("1060x640")
        root.minsize(900, 540)

        self._build_ui()
        self._refresh()
        root.protocol("WM_DELETE_WINDOW", self._on_close)

    
    # UI
    #========================================================================

    #------------------------------------------------------------------------
    # _build_ui - assemble connection bar, split panes, and bottom log
    #------------------------------------------------------------------------
    def _build_ui(self):
        pad = {"padx": 6, "pady": 4}

        # Top connection bar
        bar = ttk.Frame(self.root)
        bar.pack(fill=tk.X, **pad)

        self.status_lbl = ttk.Label(bar, text="● disconnected", foreground="#b91c1c")
        self.status_lbl.pack(side=tk.LEFT)
        ttk.Label(bar, text="{}:{}  as {}".format(
            self.core.broker, self.core.port, self.core.controller),
            foreground="#555").pack(side=tk.LEFT, padx=12)

        self.btn_disconnect = ttk.Button(bar, text="Disconnect",
                                         command=self.core.disconnect,
                                         state=tk.DISABLED)
        self.btn_disconnect.pack(side=tk.RIGHT)
        self.btn_connect = ttk.Button(bar, text="Connect",
                                      command=self._connect)
        self.btn_connect.pack(side=tk.RIGHT, padx=4)

        # Main horizontal split
        main = ttk.Frame(self.root)
        main.pack(fill=tk.BOTH, expand=True, **pad)

        # Left pane: live SENG3030 topic table
        left = ttk.LabelFrame(main, text="Live topics on SENG3030 (click to use)")
        left.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=(0, 6))

        filt = ttk.Frame(left)
        filt.pack(fill=tk.X, **pad)
        ttk.Label(filt, text="Filter:").pack(side=tk.LEFT)
        self.filter_var = tk.StringVar()
        self.filter_entry = ttk.Entry(filt, textvariable=self.filter_var)
        self.filter_entry.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=4)
        self.filter_var.trace_add("write", lambda *_: self._rebuild_topics())

        cols = ("topic", "count", "preview", "age")
        self.topics_tree = ttk.Treeview(left, columns=cols, show="headings",
                                        selectmode="browse")
        self.topics_tree.heading("topic", text="Topic")
        self.topics_tree.heading("count", text="#")
        self.topics_tree.heading("preview", text="Last payload")
        self.topics_tree.heading("age", text="s ago")
        self.topics_tree.column("topic", width=330)
        self.topics_tree.column("count", width=40, anchor=tk.E)
        self.topics_tree.column("preview", width=240)
        self.topics_tree.column("age", width=50, anchor=tk.E)
        vsb = ttk.Scrollbar(left, orient=tk.VERTICAL, command=self.topics_tree.yview)
        self.topics_tree.configure(yscrollcommand=vsb.set)
        self.topics_tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, **pad)
        vsb.pack(side=tk.RIGHT, fill=tk.Y, pady=4)
        self.topics_tree.bind("<Double-1>", self._on_topic_double_click)

        # Right pane: command builder + live device subscriptions
        right = ttk.Frame(main)
        right.pack(side=tk.RIGHT, fill=tk.BOTH, expand=False)

        # Command Builder
        cmds = ttk.LabelFrame(right, text="Command builder")
        cmds.pack(fill=tk.X)

        ttk.Label(cmds, text="Target device(s):").pack(anchor=tk.W, **pad)
        self.target_vars = {}
        tgt_row = ttk.Frame(cmds)
        tgt_row.pack(anchor=tk.W, padx=6)
        for target in self.core.targets:
            var = tk.BooleanVar(value=True)
            self.target_vars[target] = var
            ttk.Checkbutton(tgt_row, text=target, variable=var).pack(side=tk.LEFT, padx=(0, 10))

        ttk.Label(cmds, text="Topic filter (payload):").pack(anchor=tk.W, **pad)
        self.filter_combo = ttk.Combobox(cmds, values=self.core.default_filters,
                                         width=52)
        self.filter_combo.set(self.core.default_filters[0] if self.core.default_filters else "")
        self.filter_combo.pack(fill=tk.X, padx=6)

        btn_row = ttk.Frame(cmds)
        btn_row.pack(fill=tk.X, **pad)
        ttk.Button(btn_row, text="Subscribe", command=self._cmd_subscribe).pack(
            side=tk.LEFT, padx=(0, 6))
        ttk.Button(btn_row, text="Unsubscribe", command=self._cmd_unsubscribe).pack(
            side=tk.LEFT, padx=(0, 6))
        ttk.Button(btn_row, text="Unsubscribe all", command=self._cmd_unsub_all).pack(
            side=tk.LEFT)
        ttk.Label(cmds, text="Tip: double-click a topic on the left to load it here.",
                  foreground="#666").pack(anchor=tk.W, **pad)

        # Device subscriptions
        devs = ttk.LabelFrame(right, text="Device subscriptions (live)")
        devs.pack(fill=tk.BOTH, expand=True, pady=(6, 0))
        self.devs_text = tk.Text(devs, width=56, height=14, state=tk.DISABLED,
                                 font=("TkFixedFont", 9), wrap=tk.NONE)
        self.devs_text.pack(fill=tk.BOTH, expand=True, **pad)

        # Scrolling event log
        logf = ttk.LabelFrame(self.root, text="Log")
        logf.pack(fill=tk.BOTH, expand=False, **pad)
        self.log_text = tk.Text(logf, height=7, state=tk.DISABLED,
                                font=("TkFixedFont", 9))
        self.log_text.pack(fill=tk.BOTH, expand=True, **pad)


    # User Actions & Event Handlers
    #========================================================================

    #------------------------------------------------------------------------
    # _connect - initiate broker connection and toggle button states
    #------------------------------------------------------------------------
    def _connect(self):
        try:
            self.core.connect()
        except Exception as exc:
            messagebox.showerror("Connect failed", str(exc))
            return
        self.btn_connect.configure(state=tk.DISABLED)
        self.btn_disconnect.configure(state=tk.NORMAL)
        self._append_log("Connecting...")

    #------------------------------------------------------------------------
    # _on_close - cleanly shut down MQTT thread before destroying window
    #------------------------------------------------------------------------
    def _on_close(self):
        self.core.disconnect()
        self.root.destroy()

    #------------------------------------------------------------------------
    # _cmd_subscribe - send subscribe command to all checked target devices
    #------------------------------------------------------------------------
    def _cmd_subscribe(self):
        f = self.filter_combo.get().strip()
        if not f:
            messagebox.showwarning("No filter", "Enter a topic filter first.")
            return
        for target, var in self.target_vars.items():
            if var.get():
                self.core.send_subscribe(target, f)

    #------------------------------------------------------------------------
    # _cmd_unsubscribe - send unsubscribe command to all checked targets
    #------------------------------------------------------------------------
    def _cmd_unsubscribe(self):
        f = self.filter_combo.get().strip()
        if not f:
            messagebox.showwarning("No filter", "Enter a topic filter first.")
            return
        for target, var in self.target_vars.items():
            if var.get():
                self.core.send_unsubscribe(target, f)

    #------------------------------------------------------------------------
    # _cmd_unsub_all - clear all subscriptions on all checked target devices
    #------------------------------------------------------------------------
    def _cmd_unsub_all(self):
        for target, var in self.target_vars.items():
            if var.get():
                self.core.send_unsubscribe_all(target)

    #------------------------------------------------------------------------
    # _on_topic_double_click - populate Command Builder from selected row
    #------------------------------------------------------------------------
    def _on_topic_double_click(self, _event):
        sel = self.topics_tree.selection()
        if sel:
            topic = self.topics_tree.item(sel[0], "values")[0]
            self.filter_combo.set(topic)   


    # Periodic UI Refresh Loop (200 ms)

    #------------------------------------------------------------------------
    # _refresh - drain backend event queue and sync status, topics, & devices
    #------------------------------------------------------------------------
    def _refresh(self):
        try:
            for kind, data in self.core.drain_events():
                if kind == "log":
                    self._append_log(data)
                elif kind == "topic":
                    pass  # topic list rebuilt below
                elif kind == "state":
                    target, cmd, f = data
                    self._append_log("[{}] {} {}".format(target, cmd, f))
        except Exception as exc:
            self._append_log("UI error: {}".format(exc))

        if self.core.connected:
            self.status_lbl.configure(text="● connected", foreground="#15803d")
        else:
            self.status_lbl.configure(text="● disconnected", foreground="#b91c1c")
            self.btn_connect.configure(state=tk.NORMAL)
            self.btn_disconnect.configure(state=tk.DISABLED)

        self._rebuild_topics()
        self._rebuild_devices()
        self.root.after(200, self._refresh)

    #------------------------------------------------------------------------
    # _rebuild_topics - update Treeview rows in-place (capped at 300 rows)
    #------------------------------------------------------------------------
    def _rebuild_topics(self):
        rows = self.core.snapshot_topics(self.filter_var.get().strip())
        current = {self.topics_tree.item(i, "values")[0]: i
                   for i in self.topics_tree.get_children()}
        seen = set()
        for topic, count, preview, age in rows[:300]:
            seen.add(topic)
            values = (topic, count, preview, age)
            if topic in current:
                self.topics_tree.item(current[topic], values=values)
            else:
                self.topics_tree.insert("", tk.END, values=values)
        for topic, item in current.items():
            if topic not in seen:
                self.topics_tree.delete(item)

    #------------------------------------------------------------------------
    # _rebuild_devices - render each target device's active filter list
    #------------------------------------------------------------------------
    def _rebuild_devices(self):
        snap = self.core.snapshot_devices()
        lines = []
        for target in self.core.targets:
            filters = snap.get(target, [])
            lines.append("[{}]".format(target))
            if filters:
                for f in filters:
                    lines.append("    {} {}".format(
                        "SUB " if f in self.core.device_subs.get(target, set()) else "    ", f))
            else:
                lines.append("    (no subscriptions)")
        self.devs_text.configure(state=tk.NORMAL)
        self.devs_text.delete("1.0", tk.END)
        self.devs_text.insert("1.0", "\n".join(lines))
        self.devs_text.configure(state=tk.DISABLED)

    #------------------------------------------------------------------------
    # _append_log - append a line to the read-only log box and auto-scroll
    #------------------------------------------------------------------------
    def _append_log(self, line):
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.insert(tk.END, line + "\n")
        self.log_text.see(tk.END)
        self.log_text.configure(state=tk.DISABLED)


# Entry point
def main():
    root = tk.Tk()
    ControlPanelApp(root)
    root.mainloop()

if __name__ == "__main__":
    main()