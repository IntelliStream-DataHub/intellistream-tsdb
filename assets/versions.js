// SPDX-License-Identifier: AGPL-3.0-only
/* Documentation version switcher for tsdb GitHub Pages.
 * Renders a version dropdown in .topnav and, when viewing a non-latest release snapshot under /v/<tag>/
 * (or unreleased dev docs), displays a banner linking to the equivalent page on the latest release.
 * tools/build-pages.py rewrites the manifest block below when publishing gh-pages. */
(function () {
    "use strict";

    /* Placeholder manifest for unbuilt local previews of site/; tools/build-pages.py replaces
     * this block with the real release tags and page lists when building gh-pages. */
    /* TSDB_VERSIONS_DATA_START */
    var MANIFEST = {"latest":"v1.0.0-rc.1","versions":[{"id":"v1.0.0-dev","label":"v1.0.0-dev","path":"","badge":"dev","pages":["benchmarks.html","cdc.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","mcp.html","monitoring.html","operations.html","quickstart.html","server.html","sql.html","testing.html","users.html"]},{"id":"v1.0.0-rc.1","label":"v1.0.0-rc.1","path":"v/v1.0.0-rc.1/","badge":"latest","pages":["benchmarks.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","mcp.html","monitoring.html","operations.html","quickstart.html","server.html","sql.html","testing.html","users.html"]},{"id":"v0.14.0","label":"v0.14.0","path":"v/v0.14.0/","badge":"","pages":["benchmarks.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","mcp.html","monitoring.html","operations.html","quickstart.html","server.html","sql.html","testing.html","users.html"]},{"id":"v0.13.0","label":"v0.13.0","path":"v/v0.13.0/","badge":"","pages":["benchmarks.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","mcp.html","monitoring.html","operations.html","quickstart.html","server.html","sql.html","users.html"]},{"id":"v0.12.1","label":"v0.12.1","path":"v/v0.12.1/","badge":"","pages":["benchmarks.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","mcp.html","monitoring.html","operations.html","quickstart.html","server.html","sql.html","users.html"]},{"id":"v0.12.0","label":"v0.12.0","path":"v/v0.12.0/","badge":"","pages":["benchmarks.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","mcp.html","monitoring.html","operations.html","quickstart.html","server.html","sql.html","users.html"]},{"id":"v0.11.0","label":"v0.11.0","path":"v/v0.11.0/","badge":"","pages":["benchmarks.html","cli.html","clients.html","cluster.html","compression.html","concepts.html","index.html","install.html","monitoring.html","operations.html","quickstart.html","server.html","users.html"]},{"id":"v0.10.1","label":"v0.10.1","path":"v/v0.10.1/","badge":"","pages":["benchmarks.html","cli.html","clients.html","compression.html","concepts.html","index.html","install.html","operations.html","quickstart.html","server.html"]},{"id":"v0.10.0","label":"v0.10.0","path":"v/v0.10.0/","badge":"","pages":["benchmarks.html","cli.html","clients.html","compression.html","concepts.html","index.html","install.html","operations.html","quickstart.html","server.html"]},{"id":"v0.9.1","label":"v0.9.1","path":"v/v0.9.1/","badge":"","pages":["benchmarks.html","cli.html","clients.html","concepts.html","index.html","install.html","operations.html","quickstart.html","server.html"]},{"id":"v0.9.0","label":"v0.9.0","path":"v/v0.9.0/","badge":"","pages":["benchmarks.html","cli.html","clients.html","concepts.html","index.html","install.html","operations.html","quickstart.html","server.html"]}]};
    /* TSDB_VERSIONS_DATA_END */

    function detectSiteRoot() {
        var explicit = document.documentElement.getAttribute("data-tsdb-root");
        if (explicit !== null) return explicit;
        var scripts = document.getElementsByTagName("script");
        for (var i = 0; i < scripts.length; i++) {
            var src = scripts[i].getAttribute("src") || "";
            var idx = src.indexOf("assets/versions.js");
            if (idx >= 0) return src.slice(0, idx);
        }
        return document.body && document.body.classList.contains("docs") ? "../" : "";
    }

    function detectCurrentDocPage() {
        var p = window.location.pathname || "";
        var m = p.match(/\/docs\/([^\/?#]+\.html)$/);
        if (m) return m[1];
        if (/\/docs\/?$/.test(p)) return "index.html";
        if (document.body && document.body.classList.contains("docs")) return "index.html";
        return null;
    }

    function hasPage(ver, page) {
        if (!ver || !ver.pages || !page) return false;
        for (var i = 0; i < ver.pages.length; i++) {
            if (ver.pages[i] === page) return true;
        }
        return false;
    }

    function targetHref(siteRoot, targetVer, currentVer, docPage) {
        var prefix = siteRoot + (targetVer.path || "");
        var hash = window.location.hash || "";
        if (docPage) {
            if (hasPage(targetVer, docPage)) return prefix + "docs/" + docPage + hash;
            return prefix + "docs/index.html";
        }
        if (currentVer && targetVer.id === currentVer.id) return prefix + "index.html";
        return prefix + "docs/index.html";
    }

    function makeChevron() {
        var ns = "http://www.w3.org/2000/svg";
        var svg = document.createElementNS(ns, "svg");
        svg.setAttribute("viewBox", "0 0 24 24");
        svg.setAttribute("aria-hidden", "true");
        svg.setAttribute("class", "ver-chev");
        var path = document.createElementNS(ns, "path");
        path.setAttribute("d", "M6 9l6 6 6-6");
        svg.appendChild(path);
        return svg;
    }

    function initVersions() {
        var data = window.TSDB_VERSIONS || MANIFEST;
        if (!data || !data.versions || !data.versions.length) return;

        var siteRoot = detectSiteRoot();
        var docPage = detectCurrentDocPage();
        var explicitVer = document.documentElement.getAttribute("data-tsdb-ver");

        var current = null;
        var latest = null;
        for (var i = 0; i < data.versions.length; i++) {
            var v = data.versions[i];
            if (v.id === data.latest) latest = v;
            if (explicitVer && v.id === explicitVer) current = v;
        }
        if (!current) {
            for (var j = 0; j < data.versions.length; j++) {
                if ((data.versions[j].path || "") === "") {
                    current = data.versions[j];
                    break;
                }
            }
        }
        if (!current) current = data.versions[0];
        if (!latest) latest = data.versions[0];

        /* Always render the archived/dev notice banner even if a historical layout has no .topnav */
        if (latest && current.id !== latest.id && !document.querySelector(".ver-banner")) {
            var banner = document.createElement("div");
            banner.className = "ver-banner" + (docPage ? "" : " ver-banner-home");
            banner.setAttribute("role", "note");

            var msg = document.createElement("span");
            if (current.badge === "dev") {
                msg.appendChild(document.createTextNode("You are viewing unreleased development documentation ("));
            } else {
                msg.appendChild(document.createTextNode("You are viewing documentation for an older release ("));
            }
            var strong = document.createElement("strong");
            strong.textContent = current.label;
            msg.appendChild(strong);
            msg.appendChild(document.createTextNode(")."));
            banner.appendChild(msg);

            var link = document.createElement("a");
            link.href = targetHref(siteRoot, latest, current, docPage);
            link.textContent = "Switch to latest (" + latest.label + ") \u2192";
            banner.appendChild(link);

            var mainDoc = document.querySelector("main.doc");
            if (mainDoc) {
                mainDoc.insertBefore(banner, mainDoc.firstChild);
            } else {
                var mainEl = document.getElementById("main");
                if (mainEl) mainEl.insertBefore(banner, mainEl.firstChild);
            }
        }

        var nav = document.getElementById("topnav") || document.querySelector(".topnav");
        if (!nav || nav.querySelector(".ver-wrap")) return;

        var wrap = document.createElement("div");
        wrap.className = "ver-wrap";

        var btn = document.createElement("button");
        btn.type = "button";
        btn.className = "ver-btn";
        btn.id = "verBtn";
        btn.setAttribute("aria-haspopup", "menu");
        btn.setAttribute("aria-expanded", "false");
        btn.setAttribute("aria-controls", "verMenu");
        btn.setAttribute("aria-label", "Documentation version: " + current.label);

        var lbl = document.createElement("span");
        lbl.textContent = current.label;
        btn.appendChild(lbl);
        btn.appendChild(makeChevron());

        var menu = document.createElement("div");
        menu.className = "ver-menu";
        menu.id = "verMenu";
        menu.setAttribute("role", "menu");
        menu.setAttribute("aria-labelledby", "verBtn");
        menu.hidden = true;

        var items = [];
        for (var k = 0; k < data.versions.length; k++) {
            var entry = data.versions[k];
            var a = document.createElement("a");
            a.className = "ver-item";
            a.setAttribute("role", "menuitemradio");
            a.setAttribute("aria-checked", entry.id === current.id ? "true" : "false");
            a.href = targetHref(siteRoot, entry, current, docPage);

            var nameSpan = document.createElement("span");
            nameSpan.textContent = entry.label;
            a.appendChild(nameSpan);

            if (entry.badge) {
                var badge = document.createElement("span");
                badge.className = "ver-badge" + (entry.badge === "dev" ? " ver-badge-dev" : "");
                badge.textContent = entry.badge;
                a.appendChild(badge);
            }
            menu.appendChild(a);
            items.push(a);
        }

        function setOpen(open, restoreFocus) {
            if (open) {
                for (var u = 0; u < items.length; u++) {
                    items[u].href = targetHref(siteRoot, data.versions[u], current, docPage);
                }
            }
            menu.hidden = !open;
            btn.setAttribute("aria-expanded", open ? "true" : "false");
            if (!open && restoreFocus) btn.focus();
        }

        btn.addEventListener("click", function (e) {
            e.stopPropagation();
            var opening = menu.hidden;
            setOpen(opening, false);
            if (opening && items.length) {
                for (var m = 0; m < items.length; m++) {
                    if (items[m].getAttribute("aria-checked") === "true") {
                        items[m].focus();
                        return;
                    }
                }
                items[0].focus();
            }
        });

        btn.addEventListener("keydown", function (e) {
            if (e.key === "ArrowDown" || e.key === "ArrowUp") {
                e.preventDefault();
                setOpen(true, false);
                if (items.length) items[e.key === "ArrowUp" ? items.length - 1 : 0].focus();
            }
        });

        menu.addEventListener("keydown", function (e) {
            var idx = items.indexOf(document.activeElement);
            if (e.key === "Escape") {
                e.preventDefault();
                e.stopPropagation();
                setOpen(false, true);
            } else if (e.key === "ArrowDown") {
                e.preventDefault();
                if (items.length) items[(idx + 1) % items.length].focus();
            } else if (e.key === "ArrowUp") {
                e.preventDefault();
                if (items.length) items[(idx - 1 + items.length) % items.length].focus();
            } else if (e.key === "Home") {
                e.preventDefault();
                if (items.length) items[0].focus();
            } else if (e.key === "End") {
                e.preventDefault();
                if (items.length) items[items.length - 1].focus();
            } else if (e.key === "Tab") {
                setOpen(false, false);
            }
        });

        document.addEventListener("click", function (e) {
            if (!menu.hidden && !wrap.contains(e.target)) setOpen(false, false);
        });

        /* Capture phase so Escape closes the version menu before site.js's bubble-phase handler closes the mobile nav */
        document.addEventListener("keydown", function (e) {
            if (e.key === "Escape" && !menu.hidden) {
                e.stopImmediatePropagation();
                setOpen(false, true);
            }
        }, true);

        wrap.appendChild(btn);
        wrap.appendChild(menu);

        var gh = nav.querySelector("a.gh");
        if (gh) nav.insertBefore(wrap, gh);
        else nav.appendChild(wrap);
    }

    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", initVersions);
    else initVersions();
})();
