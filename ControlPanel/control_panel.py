import os
import tkinter as tk
from tkinter import ttk, messagebox

from mqtt_core import ControlPanelCore

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

class ControlPanelApp:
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

    def _build_ui(self):
        pad = {"padx": 6, "pady": 4}

        # Connection bar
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

        # Main split 
        main = ttk.Frame(self.root)
        main.pack(fill=tk.BOTH, expand=True, **pad)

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

        # Log
        logf = ttk.LabelFrame(self.root, text="Log")
        logf.pack(fill=tk.BOTH, expand=False, **pad)
        self.log_text = tk.Text(logf, height=7, state=tk.DISABLED,
                                font=("TkFixedFont", 9))
        self.log_text.pack(fill=tk.BOTH, expand=True, **pad)

    def _connect(self):
        try:
            self.core.connect()
        except Exception as exc:
            messagebox.showerror("Connect failed", str(exc))
            return
        self.btn_connect.configure(state=tk.DISABLED)
        self.btn_disconnect.configure(state=tk.NORMAL)
        self._append_log("Connecting...")

    # Actions
    def _on_close(self):
        self.core.disconnect()
        self.root.destroy()

    def _cmd_subscribe(self):
        f = self.filter_combo.get().strip()
        if not f:
            messagebox.showwarning("No filter", "Enter a topic filter first.")
            return
        for target, var in self.target_vars.items():
            if var.get():
                self.core.send_subscribe(target, f)

    def _cmd_unsubscribe(self):
        f = self.filter_combo.get().strip()
        if not f:
            messagebox.showwarning("No filter", "Enter a topic filter first.")
            return
        for target, var in self.target_vars.items():
            if var.get():
                self.core.send_unsubscribe(target, f)

    def _cmd_unsub_all(self):
        for target, var in self.target_vars.items():
            if var.get():
                self.core.send_unsubscribe_all(target)

    def _on_topic_double_click(self, _event):
        sel = self.topics_tree.selection()
        if sel:
            topic = self.topics_tree.item(sel[0], "values")[0]
            self.filter_combo.set(topic)   

    # Refresh   
    