(function () {
  "use strict";

  var INSTALL_COMMANDS = {
    unix: "curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh",
    windows: "irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex",
    cargo: "cargo install --git https://github.com/SpellingDragon/molten.git --locked molten"
  };

  var INSTALL_PROMPTS = {
    unix: "$",
    windows: "PS>",
    cargo: "$"
  };

  var TITLES = {
    en: "molten — Distributed AI Agent Runtime Kernel: 4-End Topology for Control, Reasoning & Execution",
    zh: "molten — 分布式 AI Agent 运行时内核：控制、中枢、原生推理与零密钥执行四端自由互联"
  };

  function detectInitialLang() {
    try {
      var params = new URLSearchParams(window.location.search);
      var q = (params.get("lang") || "").toLowerCase();
      if (q.indexOf("zh") === 0) return "zh";
      if (q.indexOf("en") === 0) return "en";
      var saved = window.localStorage.getItem("molten_lang");
      if (saved === "zh" || saved === "en") return saved;
    } catch (_) {}
    var nav = (navigator.language || "").toLowerCase();
    return nav.indexOf("zh") === 0 ? "zh" : "en";
  }

  function applyLang(lang) {
    var normalized = lang === "zh" ? "zh" : "en";
    document.documentElement.setAttribute("data-lang", normalized);
    document.documentElement.setAttribute("lang", normalized === "zh" ? "zh-CN" : "en");
    document.title = TITLES[normalized];

    var btns = document.querySelectorAll("[data-set-lang]");
    for (var i = 0; i < btns.length; i++) {
      var active = btns[i].getAttribute("data-set-lang") === normalized;
      btns[i].classList.toggle("active", active);
      btns[i].setAttribute("aria-pressed", active ? "true" : "false");
    }

    try {
      window.localStorage.setItem("molten_lang", normalized);
    } catch (_) {}
  }

  function copyText(text, btn) {
    var lang = document.documentElement.getAttribute("data-lang") === "zh" ? "zh" : "en";
    var labelEl = btn.querySelector(".copy-label");
    var targetEl = labelEl ? (labelEl.querySelector('[data-i18n="' + lang + '"]') || labelEl) : null;
    var orig = targetEl ? targetEl.textContent : btn.textContent;
    var doneLabel = lang === "zh" ? "已复制" : "Copied";

    function markCopied() {
      btn.classList.add("copied");
      if (targetEl) {
        targetEl.textContent = doneLabel;
      } else {
        btn.textContent = doneLabel;
      }
      window.setTimeout(function () {
        btn.classList.remove("copied");
        if (targetEl) {
          targetEl.textContent = orig;
        } else {
          btn.textContent = orig;
        }
      }, 1600);
    }

    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(markCopied, function () {
        fallbackCopy(text, markCopied);
      });
    } else {
      fallbackCopy(text, markCopied);
    }
  }

  function fallbackCopy(text, onDone) {
    var ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand("copy");
      onDone();
    } catch (_) {}
    document.body.removeChild(ta);
  }

  document.addEventListener("DOMContentLoaded", function () {
    applyLang(detectInitialLang());

    var langBtns = document.querySelectorAll("[data-set-lang]");
    for (var i = 0; i < langBtns.length; i++) {
      langBtns[i].addEventListener("click", function (e) {
        applyLang(e.currentTarget.getAttribute("data-set-lang"));
      });
    }

    var currentOs = "unix";
    var osBtns = document.querySelectorAll("[data-install-tab]");
    var cmdTextEl = document.getElementById("install-cmd-text");
    var promptEl = document.getElementById("install-prompt-char");

    for (var j = 0; j < osBtns.length; j++) {
      osBtns[j].addEventListener("click", function (e) {
        var key = e.currentTarget.getAttribute("data-install-tab");
        if (!INSTALL_COMMANDS[key]) return;
        currentOs = key;
        for (var k = 0; k < osBtns.length; k++) {
          var isAct = osBtns[k].getAttribute("data-install-tab") === key;
          osBtns[k].classList.toggle("active", isAct);
          osBtns[k].setAttribute("aria-selected", isAct ? "true" : "false");
        }
        if (cmdTextEl) cmdTextEl.textContent = INSTALL_COMMANDS[key];
        if (promptEl) promptEl.textContent = INSTALL_PROMPTS[key];
      });
    }

    var installCopyBtn = document.getElementById("copy-install-btn");
    if (installCopyBtn) {
      installCopyBtn.addEventListener("click", function () {
        copyText(INSTALL_COMMANDS[currentOs], installCopyBtn);
      });
    }

    var mediaBtns = document.querySelectorAll("[data-showcase-tab]");
    var mediaPanes = document.querySelectorAll("[data-showcase-pane]");
    for (var m = 0; m < mediaBtns.length; m++) {
      mediaBtns[m].addEventListener("click", function (e) {
        var target = e.currentTarget.getAttribute("data-showcase-tab");
        for (var n = 0; n < mediaBtns.length; n++) {
          var isMediaAct = mediaBtns[n].getAttribute("data-showcase-tab") === target;
          mediaBtns[n].classList.toggle("active", isMediaAct);
          mediaBtns[n].setAttribute("aria-selected", isMediaAct ? "true" : "false");
        }
        for (var p = 0; p < mediaPanes.length; p++) {
          var match = mediaPanes[p].getAttribute("data-showcase-pane") === target;
          if (match) {
            mediaPanes[p].removeAttribute("hidden");
          } else {
            mediaPanes[p].setAttribute("hidden", "");
          }
        }
      });
    }

    var topoBtns = document.querySelectorAll("[data-topo-tab]");
    var topoPanes = document.querySelectorAll("[data-topo-pane]");
    for (var t = 0; t < topoBtns.length; t++) {
      topoBtns[t].addEventListener("click", function (e) {
        var target = e.currentTarget.getAttribute("data-topo-tab");
        for (var u = 0; u < topoBtns.length; u++) {
          var isTopoAct = topoBtns[u].getAttribute("data-topo-tab") === target;
          topoBtns[u].classList.toggle("active", isTopoAct);
          topoBtns[u].setAttribute("aria-selected", isTopoAct ? "true" : "false");
        }
        for (var v = 0; v < topoPanes.length; v++) {
          var showTopo = topoPanes[v].getAttribute("data-topo-pane") === target;
          if (showTopo) {
            topoPanes[v].removeAttribute("hidden");
          } else {
            topoPanes[v].setAttribute("hidden", "");
          }
        }
      });
    }

    var wireBtns = document.querySelectorAll("[data-wire-tab]");
    var wirePanels = document.querySelectorAll("[data-wire-panel]");
    for (var w = 0; w < wireBtns.length; w++) {
      wireBtns[w].addEventListener("click", function (e) {
        var target = e.currentTarget.getAttribute("data-wire-tab");
        for (var x = 0; x < wireBtns.length; x++) {
          var isSel = wireBtns[x].getAttribute("data-wire-tab") === target;
          wireBtns[x].classList.toggle("active", isSel);
          wireBtns[x].setAttribute("aria-selected", isSel ? "true" : "false");
        }
        for (var y = 0; y < wirePanels.length; y++) {
          var show = wirePanels[y].getAttribute("data-wire-panel") === target;
          if (show) {
            wirePanels[y].removeAttribute("hidden");
          } else {
            wirePanels[y].setAttribute("hidden", "");
          }
        }
      });
    }

    var snippetBtns = document.querySelectorAll("[data-copy-target]");
    for (var s = 0; s < snippetBtns.length; s++) {
      snippetBtns[s].addEventListener("click", function (e) {
        var btn = e.currentTarget;
        var id = btn.getAttribute("data-copy-target");
        var codeEl = document.getElementById(id);
        if (codeEl) {
          copyText(codeEl.textContent.trim(), btn);
        }
      });
    }
  });
})();
