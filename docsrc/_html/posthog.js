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

  // Links made by the "Run this bot in BotSpot" experiment carry this marker.
  // They already point at one Marketplace listing with their own tracking, so
  // the destination and challenge rewriters below must never touch them.
  function isRunInBotspotLink(anchor) {
    return Boolean(anchor && anchor.getAttribute && anchor.getAttribute("data-run-in-botspot") === "1");
  }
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
      if (anchor.getAttribute("data-trailer-link") === "1" || isRunInBotspotLink(anchor)) {
        continue;
      }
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

  // Second docs experiment. It takes over only when PostHog returns one of its
  // variants for this visitor. Then the destination test above is never read,
  // so it records no exposure. While this flag returns nothing (for example an
  // unlaunched draft), the destination test runs exactly as before.
  var CHALLENGE_AB_FLAG = "lumibot_docs_challenge_ab_v1";
  var CHALLENGE_URL = "https://botspot.trade/challenges";
  var BOOTCAMP_URL = "https://botspot.trade/courses/ai-trading-bootcamp";
  var TRAILER_EMBED_URL = "https://www.youtube-nocookie.com/embed/FitcOYOth4k?rel=0&modestbranding=1&playsinline=1";
  var TRAILER_CLASS = "lumibot-bootcamp-trailer";
  var TRAILER_COPY = {
    control: {
      text: "Watch the AI Trading Bootcamp trailer.",
      link: "See the Bootcamp",
      url: BOOTCAMP_URL
    },
    challenge: {
      text: "Watch the AI Trading Bootcamp trailer, then join the free 7-day AI Trading Challenge.",
      link: "Join the free Challenge",
      url: CHALLENGE_URL
    }
  };
  // Click events report the experiment that actually shaped this page.
  var activeDestinationFlag = DESTINATION_AB_FLAG;
  var activeChallengeArm = "";

  function readChallengeVariant(posthog) {
    try {
      // send_event: false reads the flag without an exposure event, so visitors
      // outside this experiment never show up in its results.
      var variant = posthog.getFeatureFlag(CHALLENGE_AB_FLAG, { send_event: false });
      return variant === "control" || variant === "challenge" ? variant : "";
    } catch (error) {
      return "";
    }
  }

  function tagChallengeExperiment(parsed, arm) {
    parsed.searchParams.set("utm_exp_flag", CHALLENGE_AB_FLAG);
    parsed.searchParams.set("utm_exp_arm", arm);
    return parsed.toString();
  }

  function rewriteChallengeDestinationUrl(href, arm, pagePathname) {
    if (!href) {
      return href;
    }
    var normalizedArm = arm === "challenge" ? "challenge" : "control";
    try {
      var parsed = new URL(href);
      if (parsed.hostname !== "botspot.trade" && !parsed.hostname.endsWith(".botspot.trade")) {
        return href;
      }
      var targetPath = parsed.pathname || "/";
      var isSales = targetPath === "/sales" || targetPath.indexOf("/sales/") === 0;
      var isBootcamp = targetPath === "/courses/ai-trading-bootcamp" || targetPath.indexOf("/courses/ai-trading-bootcamp/") === 0;
      var isCoursesIndex = targetPath === "/courses" || targetPath === "/courses/";
      if (!isSales && !isBootcamp && !(normalizedArm === "challenge" && isCoursesIndex)) {
        return href;
      }
      if (normalizedArm === "control") {
        // Keep the #663530 winning arm (/agents or /marketplace) so retired /sales never returns.
        parsed.pathname = isAiExamplePage(pagePathname) ? "/marketplace" : "/agents";
        return tagChallengeExperiment(parsed, normalizedArm);
      }
      // Keep only campaign tags: sales-page parameters such as showLogin,
      // prompt and sample do not apply to the challenge page.
      var challenge = new URL(CHALLENGE_URL);
      parsed.searchParams.forEach(function (value, key) {
        if (key.indexOf("utm_") === 0) {
          challenge.searchParams.append(key, value);
        }
      });
      return tagChallengeExperiment(challenge, normalizedArm);
    } catch (error) {
      return href;
    }
  }

  function applyChallengeAbLinks(arm) {
    // Same original-href store as the destination test, so either experiment
    // always rewrites from the authored link.
    var links = document.querySelectorAll('a[href*="botspot.trade"]');
    for (var i = 0; i < links.length; i++) {
      var anchor = links[i];
      if (anchor.getAttribute("data-trailer-link") === "1" || isRunInBotspotLink(anchor)) {
        continue;
      }
      if (!anchor.getAttribute("data-orig-href")) {
        anchor.setAttribute("data-orig-href", anchor.href);
      }
      var originalHref = anchor.getAttribute("data-orig-href") || anchor.href;
      var updatedHref = rewriteChallengeDestinationUrl(originalHref, arm, window.location.pathname);
      if (updatedHref && updatedHref !== anchor.href) {
        anchor.href = updatedHref;
      }
    }
  }

  function buildBootcampTrailer(arm) {
    var copy = TRAILER_COPY[arm];
    var block = document.createElement("div");
    block.className = TRAILER_CLASS;
    block.setAttribute("data-experiment-arm", arm);

    var frame = document.createElement("div");
    frame.className = TRAILER_CLASS + "-frame";
    var iframe = document.createElement("iframe");
    iframe.setAttribute("title", "AI Trading Bootcamp trailer");
    iframe.setAttribute("loading", "lazy");
    iframe.setAttribute("allow", "accelerometer; clipboard-write; encrypted-media; gyroscope; picture-in-picture; web-share");
    iframe.setAttribute("allowfullscreen", "");
    iframe.setAttribute("referrerpolicy", "strict-origin-when-cross-origin");
    iframe.setAttribute("src", TRAILER_EMBED_URL);
    frame.appendChild(iframe);
    block.appendChild(frame);

    var linkUrl = new URL(copy.url);
    linkUrl.searchParams.set("utm_source", "documentation");
    linkUrl.searchParams.set("utm_medium", "docs");
    linkUrl.searchParams.set("utm_campaign", "lumibot_ai_trading");
    linkUrl.searchParams.set("utm_content", "trailer");
    var link = document.createElement("a");
    link.setAttribute("data-trailer-link", "1");
    link.href = tagChallengeExperiment(linkUrl, arm);
    link.textContent = copy.link;

    var text = document.createElement("p");
    text.className = TRAILER_CLASS + "-text";
    text.appendChild(document.createTextNode(copy.text + " "));
    text.appendChild(link);
    block.appendChild(text);
    return block;
  }

  // Where the trailer goes, chosen so it never moves anything the reader can
  // currently see (no layout shift): always below the bottom of the viewport.
  function findTrailerSpot(callout) {
    var viewportBottom = window.innerHeight || 0;
    // 1. The callout ends below the viewport: right after it.
    if (callout.getBoundingClientRect().bottom > viewportBottom) {
      return { parent: callout.parentNode, before: callout.nextSibling };
    }
    var article = document.querySelector('article[role="main"]') || document.querySelector("article");
    if (!article) {
      return null;
    }
    // 2. Before the first section heading below the viewport: h2, or h3 when
    // the page has no h2.
    var headings = article.querySelectorAll("h2");
    if (!headings.length) {
      headings = article.querySelectorAll("h3");
    }
    for (var i = 0; i < headings.length; i++) {
      if (headings[i].getBoundingClientRect().top > viewportBottom) {
        // Sphinx wraps each heading in its own section. Going before that
        // section keeps "#section" links landing on the heading.
        var parent = headings[i].parentNode;
        var target = parent && parent.tagName === "SECTION" ? parent : headings[i];
        return { parent: target.parentNode, before: target };
      }
    }
    // 3. Otherwise the end of the article, before the footer and the
    // previous/next links (both sit outside the article).
    return { parent: article, before: null };
  }

  function showBootcampTrailer(arm) {
    if (!document.querySelector || !document.createElement) {
      return;
    }
    // Once per page, and only on pages with the shared BotSpot MCP callout
    // (docsrc/_snippets/botspot_mcp_callout.rst).
    var existing = document.querySelector("." + TRAILER_CLASS);
    if (existing) {
      if (existing.getAttribute("data-experiment-arm") !== arm) {
        // Same spot, new copy: nothing else on the page moves.
        existing.parentNode.insertBefore(buildBootcampTrailer(arm), existing);
        existing.parentNode.removeChild(existing);
      }
      return;
    }
    var callout = document.querySelector(".botspot-mcp-callout");
    if (!callout || !callout.parentNode) {
      return;
    }
    var spot = findTrailerSpot(callout);
    if (spot && spot.parent) {
      spot.parent.insertBefore(buildBootcampTrailer(arm), spot.before);
    }
  }

  // Returns true when this visitor is in the challenge experiment. Once a page
  // has used it, later flag refreshes keep it, so the destination test is never
  // read (and never exposed) on that page.
  function runChallengeExperiment(posthog) {
    var arm = readChallengeVariant(posthog);
    if (arm) {
      try {
        // Read again with default options so PostHog records the exposure.
        posthog.getFeatureFlag(CHALLENGE_AB_FLAG);
      } catch (error) {
        // Exposure tracking must never block the page.
      }
    }
    arm = arm || activeChallengeArm;
    if (!arm) {
      return false;
    }
    activeChallengeArm = arm;
    activeDestinationFlag = CHALLENGE_AB_FLAG;
    activeDestinationArm = arm;
    try {
      if (typeof document !== "undefined" && document.querySelectorAll) {
        applyChallengeAbLinks(arm);
        showBootcampTrailer(arm);
      }
    } catch (error) {
      // Stay out of the destination test even if this page is unusual.
    }
    return true;
  }

  // Third docs experiment, independent of the two above. AI example pages that
  // have a matching BotSpot Marketplace listing carry a hidden placeholder:
  //   <div class="botspot-run-in-botspot" data-botspot-listing-url="..." hidden></div>
  // Only those pages read the flag, so only they enter the experiment and
  // record exposure. "control" (or anything unexpected) leaves the placeholder
  // hidden and the page unchanged; "button" fills it with a button that opens
  // that example's own listing, where the reader can copy and run the bot.
  var RUN_IN_BOTSPOT_FLAG = "lumibot_docs_run_in_botspot_v1";
  var RUN_IN_BOTSPOT_CLASS = "botspot-run-in-botspot";
  var RUN_IN_BOTSPOT_TEXT = "Run this bot in BotSpot";
  var RUN_IN_BOTSPOT_NOTE = "Copy it to your free BotSpot account and run it on paper or live. No setup.";

  function buildRunInBotspotUrl(listingUrl) {
    var parsed = new URL(listingUrl);
    parsed.searchParams.set("utm_source", "documentation");
    parsed.searchParams.set("utm_medium", "docs");
    parsed.searchParams.set("utm_campaign", "lumibot_ai_examples");
    parsed.searchParams.set("utm_content", "run_in_botspot_button");
    parsed.searchParams.set("utm_exp_flag", RUN_IN_BOTSPOT_FLAG);
    parsed.searchParams.set("utm_exp_arm", "button");
    return parsed.toString();
  }

  function isMarketplaceListingUrl(value) {
    try {
      var parsed = new URL(value);
      return parsed.protocol === "https:" && parsed.hostname === "botspot.trade" &&
        parsed.pathname.indexOf("/marketplace/strategy/") === 0;
    } catch (error) {
      return false;
    }
  }

  function runRunInBotspotExperiment(posthog) {
    if (typeof document === "undefined" || !document.querySelector) {
      return;
    }
    var placeholder = document.querySelector("." + RUN_IN_BOTSPOT_CLASS);
    if (!placeholder) {
      // No placeholder: this page is not in the experiment. Never read the flag.
      return;
    }
    var listingUrl = placeholder.getAttribute("data-botspot-listing-url") || "";
    if (!isMarketplaceListingUrl(listingUrl)) {
      return;
    }
    var variant;
    try {
      // Default read, so PostHog records the $feature_flag_called exposure.
      variant = posthog.getFeatureFlag(RUN_IN_BOTSPOT_FLAG);
    } catch (error) {
      return;
    }
    if (variant !== "button" || placeholder.getAttribute("data-experiment-arm")) {
      // Control, missing or unknown values keep the page exactly as authored.
      // A page that already shows the button keeps it when flags reload.
      return;
    }

    var link = document.createElement("a");
    link.className = "course-button course-button-primary " + RUN_IN_BOTSPOT_CLASS + "-button";
    link.href = buildRunInBotspotUrl(listingUrl);
    link.setAttribute("data-run-in-botspot", "1");
    link.setAttribute("data-listing-url", listingUrl);
    link.textContent = RUN_IN_BOTSPOT_TEXT;

    var note = document.createElement("p");
    note.className = RUN_IN_BOTSPOT_CLASS + "-note";
    note.textContent = RUN_IN_BOTSPOT_NOTE;

    placeholder.appendChild(link);
    placeholder.appendChild(note);
    placeholder.setAttribute("data-experiment-arm", "button");
    placeholder.removeAttribute("hidden");
  }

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
              runRunInBotspotExperiment(posthog);
            } catch (error) {
              // The button experiment must never block the page or the other tests.
            }
            // The challenge experiment is checked first; the destination test
            // below only runs when that flag returns nothing.
            if (runChallengeExperiment(posthog)) {
              return;
            }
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
    if (link.getAttribute && link.getAttribute("data-run-in-botspot") === "1") {
      capture("lumibot_docs_run_in_botspot_click", {
        listing_url: link.getAttribute("data-listing-url") || "",
        page_path: window.location.pathname,
        arm: "button"
      });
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
        destination_ab_flag: activeDestinationFlag,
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
