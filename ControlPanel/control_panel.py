import os
import tkinter as tk
from tkinter import ttk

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