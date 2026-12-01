(function () {
  "use strict";

  var hostname = window.location.hostname;
  var isProductionDocs =
    hostname === "lumibot.lumiwealth.com" ||
    hostname === "www.lumibot.lumiwealth.com";

  if (!isProductionDocs) {
    return;
  }

  var posthogKey = "phc_BjxXrbWQHXV7UnjhtkUuMGaVB3iMg4Tq68KGcAZxwAE";
  var posthogHost = "https://us.i.posthog.com";

  function getParam(name) {
    return new URLSearchParams(window.location.search).get(name) || "";
  }

  function baseProperties() {
    return {
      site: "lumibot_docs",
      docs_host: window.location.hostname,
      page_path: window.location.pathname,
      page_title: document.title,
      referrer: document.referrer || "",
      utm_source: getParam("utm_source"),
      utm_medium: getParam("utm_medium"),
      utm_campaign: getParam("utm_campaign"),
      utm_content: getParam("utm_content"),
      utm_term: getParam("utm_term")
    };
  }

  function capture(name, properties) {
    if (!window.posthog || typeof window.posthog.capture !== "function") {
      return;
    }
    window.posthog.capture(name, Object.assign(baseProperties(), properties || {}));
  }

  function isBrowserExtensionException(event) {
    if (!event || event.event !== "$exception") {
      return false;
    }

    var properties = event.properties || {};
    var exceptions = properties.$exception_list || [];
    var extensionPath = /^(webkit-masked-url|chrome-extension|moz-extension|safari-web-extension|safari-extension):/i;
    var extensionMessage = /\b(?:chrome\.runtime|browser\.runtime|runtime\.(?:sendMessage|connect))\b|\btabs:outgoing\b|\bNo Listener: tabs:|\bExtension context invalidated\b|\bReceiving end does not exist\b|\b(?:chrome-extension|moz-extension|safari-web-extension|safari-extension|webkit-masked-url):\/\//i;
    var hasNamedFrame = false;
    var hasExtensionMessage = typeof properties.$exception_message === "string" &&
      extensionMessage.test(properties.$exception_message);

    for (var i = 0; i < exceptions.length; i++) {
      var exception = exceptions[i] || {};
      if (typeof exception.value === "string" && extensionMessage.test(exception.value)) {
        hasExtensionMessage = true;
      }
      var frames = (exception.stacktrace && exception.stacktrace.frames) || [];
      for (var j = 0; j < frames.length; j++) {
        var frame = frames[j] || {};
        var paths = [frame.filename, frame.abs_path, frame.url];
        for (var k = 0; k < paths.length; k++) {
          // Empty paths provide no evidence; any non-extension path keeps the event.
          if (typeof paths[k] === "string" && paths[k]) {
            hasNamedFrame = true;
            if (!extensionPath.test(paths[k])) {
              return false;
            }
          }
        }
      }
    }

    return hasNamedFrame || hasExtensionMessage;
  }

  window.__lumibotDocsPostHogLoaded = window.__lumibotDocsPostHogLoaded || false;
  if (window.__lumibotDocsPostHogLoaded) {
    return;
  }
  window.__lumibotDocsPostHogLoaded = true;

  var DESTINATION_AB_FLAG = "lumibot_docs_destination_ab_v1";
  var activeDestinationArm = "control";

  function isAiExamplePage(pathname) {
    var path = String(pathname || "");
    return /\/agents_example[^/]*\.html$/i.test(path) || /\/agents_examples\.html$/i.test(path);
  }

  function rewriteBotspotDestinationUrl(href, pagePathname, arm) {
    if (!href) {
      return href;
    }
    var normalizedArm = arm === "test" ? "test" : "control";
    try {
      var parsed = new URL(href);
      if (parsed.hostname !== "botspot.trade" && !parsed.hostname.endsWith(".botspot.trade")) {
        return href;
      }
      var targetPath = parsed.pathname || "/";
      var isSales = targetPath === "/sales" || targetPath.indexOf("/sales/") === 0;
      var isColdBootcamp = targetPath === "/courses/ai-trading-bootcamp" || targetPath.indexOf("/courses/ai-trading-bootcamp/") === 0;
      if (!isSales && !isColdBootcamp) {
        return href;
      }
      if (normalizedArm === "test") {
        parsed.pathname = isAiExamplePage(pagePathname) ? "/marketplace" : "/agents";
      }
      parsed.searchParams.set("utm_exp_flag", DESTINATION_AB_FLAG);
      parsed.searchParams.set("utm_exp_arm", normalizedArm);
      return parsed.toString();
    } catch (error) {
      return href;
    }
  }

  function applyDestinationAbLinks(arm) {
    activeDestinationArm = arm === "test" ? "test" : "control";
    if (typeof document === "undefined" || !document.querySelectorAll) {
      return;
    }
    var links = document.querySelectorAll('a[href*="botspot.trade"]');
    for (var i = 0; i < links.length; i++) {
      var anchor = links[i];
      if (!anchor.getAttribute("data-orig-href")) {
        anchor.setAttribute("data-orig-href", anchor.href);
      }
      var originalHref = anchor.getAttribute("data-orig-href") || anchor.href;
      var updatedHref = rewriteBotspotDestinationUrl(originalHref, window.location.pathname, activeDestinationArm);
      if (updatedHref && updatedHref !== anchor.href) {
        anchor.href = updatedHref;
      }
    }
  }

  window.__lumibotRewriteBotspotDestinationUrl = rewriteBotspotDestinationUrl;

  var script = document.createElement("script");
  script.async = true;
  script.src = "https://us-assets.i.posthog.com/static/array.js";
  script.onload = function () {
    if (!window.posthog || typeof window.posthog.init !== "function") {
      return;
    }

    window.posthog.init(posthogKey, {
      api_host: posthogHost,
      person_profiles: "identified_only",
      capture_pageview: true,
      capture_pageleave: true,
      autocapture: true,
      persistence: "localStorage+cookie",
      before_send: function (event) {
        try {
          return isBrowserExtensionException(event) ? null : event;
        } catch (error) {
          return event;
        }
      },
      loaded: function (posthog) {
        posthog.register({
          site: "lumibot_docs",
          docs_host: window.location.hostname
        });
        capture("lumibot_docs_pageview");
        if (typeof posthog.onFeatureFlags === "function") {
          posthog.onFeatureFlags(function () {
            try {
              var variant = posthog.getFeatureFlag(DESTINATION_AB_FLAG);
              applyDestinationAbLinks(variant === "test" ? "test" : "control");
            } catch (error) {
              applyDestinationAbLinks("control");
            }
          });
        }
      }
    });
  };
  document.head.appendChild(script);

  document.addEventListener("click", function (event) {
    var link = event.target && event.target.closest ? event.target.closest("a[href]") : null;
    if (!link) {
      return;
    }

    var href = link.href || "";
    if (!href) {
      return;
    }

    var route = "";
    if (link.closest(".lumibot-start-routes")) {
      if (link.hash === "#first-python-backtest") route = "python_backtest";
      else if (link.pathname.endsWith("/agents_quickstart.html")) route = "ai_agent";
      else if (link.pathname.endsWith("/agents_examples.html")) route = "ai_examples";
      else if (link.pathname.endsWith("/examples.html")) route = "python_examples";
      else if (link.pathname.endsWith("/agents_example_ai_iron_condor.html")) route = "options";
    } else if (link.closest(".lumibot-partnership-route")) {
      route = "partnership";
    }
    if (route) {
      capture("lumibot_docs_start_click", {
        route: route,
        link_path: link.pathname || "",
        link_hash: link.hash || ""
      });
    }
    if (link.protocol === "mailto:") {
      if (window.location.pathname.endsWith("/PARTNERSHIPS.html")) {
        capture("lumibot_docs_partnership_contact_click", { route: "email" });
      }
      return;
    }

    if (link.hostname === "botspot.trade" || link.hostname.endsWith(".botspot.trade")) {
      capture("lumibot_docs_botspot_click", {
        link_text: (link.textContent || "").trim().slice(0, 120),
        link_href: href,
        link_path: link.pathname || "",
        destination: link.pathname.startsWith("/challenges") ? "challenge" :
          link.pathname.startsWith("/courses/ai-trading-bootcamp") ? "bootcamp" :
          link.pathname.startsWith("/marketplace") ? "marketplace" :
          link.pathname === "/agents" ? "mcp" : "other",
        link_utm_content: new URLSearchParams(link.search).get("utm_content") || "",
        destination_ab_flag: DESTINATION_AB_FLAG,
        destination_ab_arm: activeDestinationArm
      });
      return;
    }

    if (link.hostname && link.hostname !== window.location.hostname) {
      capture("lumibot_docs_outbound_click", {
        link_text: (link.textContent || "").trim().slice(0, 120),
        link_href: href,
        link_host: link.hostname
      });
    }
  });
})();
