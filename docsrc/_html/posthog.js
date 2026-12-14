(function () {
  "use strict";

  var hostname = window.location.hostname;
  var isProductionDocs =
    hostname === "lumibot.lumiwealth.com" ||
    hostname === "www.lumibot.lumiwealth.com";
  var isLocalPreview =
    hostname === "localhost" ||
    hostname === "127.0.0.1";

  function getParam(name) {
    return new URLSearchParams(window.location.search).get(name) || "";
  }

  var COMPONENT_AB_CONFIG = {
    mcp: {
      flag: "lumibot_docs_mcp_card_abc_v1",
      queryParam: "mcp_ab",
      variants: {
        control: {},
        skip_setup: {
          title: "Build, Backtest, and Deploy LumiBot Bots Without Wiring Data or Servers",
          copy: "Plug BotSpot MCP into Claude, ChatGPT, Codex, or Cursor in 60 seconds. Your assistant gets verified LumiBot skills, free news and SEC filings, cloud tear sheets, and one-click broker linking.",
          cta: "Connect BotSpot MCP Free \u2192"
        },
        superpowers: {
          title: "Give Claude and Codex Live Market Data, Cloud Backtests, and Broker Tools",
          copy: "Generic AI assistants only guess Python code. Connect the free BotSpot MCP so your assistant tests strategies on real history, reads trade logs, browses Marketplace bots, and prepares live deployments.",
          cta: "Add Free MCP Tools \u2192"
        }
      }
    },
    hosting: {
      flag: "lumibot_docs_hosting_card_abc_v1",
      queryParam: "hosting_ab",
      variants: {
        control: {},
        close_laptop: {
          title: "Close Your Laptop and Keep Your LumiBot Trading on Schedule",
          copy: "Stop running bots from a local terminal or paying for idle cloud VMs. Run scheduled or always-on LumiBot strategies in managed cloud infrastructure with built-in SEC data, charts, and broker connections.",
          cta: "Host on BotSpot Cloud \u2192"
        },
        same_code: {
          title: "Bring Your LumiBot Code to Managed Cloud Hosting in Minutes",
          copy: "Keep the exact Strategy class you backtested locally. Skip Docker configs, server patching, and manual secret files with built-in broker linking, live fill audits, and 24/7 uptime monitoring.",
          cta: "Start Hosting Free \u2192"
        }
      }
    },
    competition: {
      flag: "lumibot_docs_competition_card_abc_v1",
      queryParam: "competition_ab",
      variants: {
        control: {},
        prove_strategy: {
          badge: "FREE WEEKLY COMPETITION",
          title: "Put Your LumiBot Strategy Against Rob Grzesik for a $50 Cash Bounty",
          copy: "Don't just backtest in private. Enter any AI or Python strategy using a free practice account or your own broker, climb the live leaderboard, and win $50 when you beat Rob's weekly return.",
          cta: "Challenge Rob Free \u2192"
        },
        rollover_jackpot: {
          badge: "$50 ROLLOVER BOUNTY",
          title: "Beat Rob's Weekly Return and Claim the $50 AI Trading Bounty",
          copy: "Free to enter, no credit card required. Trade with your broker or a free practice account against Rob Grzesik (creator of LumiBot). If nobody beats Rob, the prize rolls over into next week's pot.",
          cta: "Claim Your Free Spot \u2192"
        }
      }
    }
  };

  function getValidLocalComponentPreview(componentName) {
    if (!isLocalPreview) {
      return "";
    }
    var config = COMPONENT_AB_CONFIG[componentName];
    if (!config) {
      return "";
    }
    var candidate = getParam(config.queryParam);
    return candidate && Object.prototype.hasOwnProperty.call(config.variants, candidate)
      ? candidate
      : "";
  }

  var localChallengePreview = isLocalPreview ? getParam("challenge_ab") : "";
  if (localChallengePreview !== "control" && localChallengePreview !== "challenge") {
    localChallengePreview = "";
  }
  var localRibbonCopyPreview = isLocalPreview ? getParam("ribbon_copy") : "";
  var localRunInBotspotPreview =
    isLocalPreview && getParam("run_in_botspot") === "button" ? "button" : "";
  var localComponentPreviews = {
    mcp: getValidLocalComponentPreview("mcp"),
    hosting: getValidLocalComponentPreview("hosting"),
    competition: getValidLocalComponentPreview("competition")
  };
  var hasLocalComponentPreview = Boolean(
    localComponentPreviews.mcp ||
    localComponentPreviews.hosting ||
    localComponentPreviews.competition
  );

  if (
    !isProductionDocs &&
    !localChallengePreview &&
    !localRunInBotspotPreview &&
    !hasLocalComponentPreview
  ) {
    return;
  }

  var posthogKey = "phc_BjxXrbWQHXV7UnjhtkUuMGaVB3iMg4Tq68KGcAZxwAE";
  var posthogHost = "https://us.i.posthog.com";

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
      if (
        anchor.getAttribute("data-ribbon-link") === "1" ||
        isRunInBotspotLink(anchor)
      ) {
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
  var RIBBON_CLASS = "lumibot-challenge-ribbon";
  var RIBBON_DISMISS_KEY = "lumibot_challenge_ribbon_dismissed_v1";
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

  function isBotspotChallengeUrl(href) {
    if (!href) {
      return false;
    }
    try {
      var parsed = new URL(href);
      if (parsed.hostname !== "botspot.trade" && !parsed.hostname.endsWith(".botspot.trade")) {
        return false;
      }
      var targetPath = parsed.pathname || "/";
      return targetPath === "/challenges" || targetPath.indexOf("/challenges/") === 0;
    } catch (error) {
      return false;
    }
  }

  function hasSiblingChallengeLink(anchor) {
    var parent = anchor && anchor.parentNode;
    if (!parent || !parent.querySelectorAll) {
      return false;
    }
    var siblings = parent.querySelectorAll("a");
    for (var i = 0; i < siblings.length; i++) {
      var other = siblings[i];
      if (other === anchor) {
        continue;
      }
      var otherHref = (other.getAttribute && other.getAttribute("data-orig-href")) || other.href || "";
      if (isBotspotChallengeUrl(otherHref)) {
        return true;
      }
    }
    return false;
  }

  function isEducationHref(href) {
    try {
      var parsed = new URL(href);
      if (parsed.hostname !== "botspot.trade" && !parsed.hostname.endsWith(".botspot.trade")) {
        return false;
      }
      var targetPath = parsed.pathname || "/";
      return (
        targetPath === "/courses" ||
        targetPath === "/courses/" ||
        targetPath === "/courses/ai-trading-bootcamp" ||
        targetPath.indexOf("/courses/ai-trading-bootcamp/") === 0
      );
    } catch (error) {
      return false;
    }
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
      if (normalizedArm === "control" || isSales) {
        // Keep genuine deploy/product links honest (#663530 winner: /agents or /marketplace).
        // Never bait-and-switch technical deploy links into /challenges.
        parsed.pathname = isAiExamplePage(pagePathname) ? "/marketplace" : "/agents";
        return tagChallengeExperiment(parsed, normalizedArm);
      }
      // Keep only campaign tags: course-only parameters do not apply to /challenges.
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
      if (
        anchor.getAttribute("data-ribbon-link") === "1" ||
        isRunInBotspotLink(anchor)
      ) {
        continue;
      }
      if (!anchor.getAttribute("data-orig-href")) {
        anchor.setAttribute("data-orig-href", anchor.href);
      }
      var originalHref = anchor.getAttribute("data-orig-href") || anchor.href;
      if (anchor.getAttribute("data-footer-challenge-link") === "1") {
        try {
          var taggedFooterHref = arm === "challenge"
            ? tagChallengeExperiment(new URL(originalHref), "challenge")
            : originalHref;
          if (taggedFooterHref && taggedFooterHref !== anchor.href) {
            anchor.href = taggedFooterHref;
          }
        } catch (error) {
          // Keep original footer link if URL parsing fails.
        }
        continue;
      }
      if (arm === "challenge" && isEducationHref(originalHref) && hasSiblingChallengeLink(anchor)) {
        if (anchor.href !== originalHref) {
          anchor.href = originalHref;
        }
        continue;
      }
      var updatedHref = rewriteChallengeDestinationUrl(originalHref, arm, window.location.pathname);
      if (updatedHref && updatedHref !== anchor.href) {
        anchor.href = updatedHref;
      }
    }
  }

  function isRibbonDismissed() {
    try {
      if (window.localStorage && window.localStorage.getItem(RIBBON_DISMISS_KEY) === "1") {
        return true;
      }
    } catch (error) {
      // Storage may be unavailable in private browsing or test sandboxes.
    }
    try {
      if (window.sessionStorage && window.sessionStorage.getItem(RIBBON_DISMISS_KEY) === "1") {
        return true;
      }
    } catch (error) {
      // Ignore storage restrictions.
    }
    return false;
  }

  function markRibbonDismissed() {
    try {
      if (window.localStorage) {
        window.localStorage.setItem(RIBBON_DISMISS_KEY, "1");
      }
    } catch (error) {
      // Ignore storage restrictions.
    }
    try {
      if (window.sessionStorage) {
        window.sessionStorage.setItem(RIBBON_DISMISS_KEY, "1");
      }
    } catch (error) {
      // Ignore storage restrictions.
    }
  }

  // Optional PostHog flag payload copy presets for future approved banner
  // wording tests on lumibot_docs_challenge_ab_v1 without altering the active
  // #684550 flag call sequence or control/challenge exposure counts.
  var RIBBON_COPY_VARIANTS = {
    default: {
      prize: "Win $50",
      desktopCopy: "Beat Rob in the Free Weekly AI Trading Competition",
      mobileCopy: "Free AI Trading Competition",
      ctaDesktop: "Join Free \u2192",
      ctaMobile: "Join Free \u2192"
    },
    curiosity_no_dollar: {
      prize: "Can You Beat Rob?",
      desktopCopy: "Enter the Free Weekly AI Trading Competition",
      mobileCopy: "Free AI Trading Competition",
      ctaDesktop: "Enter Free \u2192",
      ctaMobile: "Enter Free \u2192"
    },
    bounty_rollover: {
      prize: "$50 Bounty",
      desktopCopy: "Beat Rob With a Free Practice Account \u00b7 Unclaimed Prizes Roll Over",
      mobileCopy: "Beat Rob (Free Practice)",
      ctaDesktop: "Claim Your Spot \u2192",
      ctaMobile: "Join Free \u2192"
    },
    creator_duel: {
      prize: "Win $50",
      desktopCopy: "Your AI Strategy vs. Rob Grzesik \u00b7 Free Weekly Competition",
      mobileCopy: "Your AI vs. Rob Grzesik",
      ctaDesktop: "Compete Free \u2192",
      ctaMobile: "Compete \u2192"
    }
  };
  var activeRibbonCopyVariant = "default";

  function resolveRibbonCopy(posthog, overrideVariant) {
    var variantKey = "default";
    var payload = null;
    if (overrideVariant && Object.prototype.hasOwnProperty.call(RIBBON_COPY_VARIANTS, overrideVariant)) {
      variantKey = overrideVariant;
    } else if (posthog && typeof posthog.getFeatureFlagPayload === "function") {
      try {
        payload = posthog.getFeatureFlagPayload(CHALLENGE_AB_FLAG);
      } catch (error) {
        payload = null;
      }
      if (payload && typeof payload === "object") {
        var named = typeof payload.copy_variant === "string"
          ? payload.copy_variant
          : (typeof payload.ribbon_copy === "string" ? payload.ribbon_copy : "");
        if (named && Object.prototype.hasOwnProperty.call(RIBBON_COPY_VARIANTS, named)) {
          variantKey = named;
        }
      }
    }
    var base = RIBBON_COPY_VARIANTS[variantKey] || RIBBON_COPY_VARIANTS.default;
    var resolved = {
      key: variantKey,
      prize: base.prize,
      desktopCopy: base.desktopCopy,
      mobileCopy: base.mobileCopy,
      ctaDesktop: base.ctaDesktop,
      ctaMobile: base.ctaMobile
    };
    if (payload && typeof payload === "object") {
      if (typeof payload.prize === "string" && payload.prize.trim()) {
        resolved.prize = payload.prize.trim();
      }
      if (typeof payload.desktop_copy === "string" && payload.desktop_copy.trim()) {
        resolved.desktopCopy = payload.desktop_copy.trim();
      }
      if (typeof payload.mobile_copy === "string" && payload.mobile_copy.trim()) {
        resolved.mobileCopy = payload.mobile_copy.trim();
      }
      if (typeof payload.cta_desktop === "string" && payload.cta_desktop.trim()) {
        resolved.ctaDesktop = payload.cta_desktop.trim();
      }
      if (typeof payload.cta_mobile === "string" && payload.cta_mobile.trim()) {
        resolved.ctaMobile = payload.cta_mobile.trim();
      }
    }
    return resolved;
  }

  function buildChallengeRibbon(copyConfig) {
    var copy = copyConfig || RIBBON_COPY_VARIANTS.default;
    var copyKey = (copyConfig && copyConfig.key) || "default";
    activeRibbonCopyVariant = copyKey;

    var ribbon = document.createElement("div");
    ribbon.className = RIBBON_CLASS;
    ribbon.setAttribute("role", "region");
    ribbon.setAttribute("aria-label", "Free Weekly AI Trading Competition");
    ribbon.setAttribute("data-experiment-arm", "challenge");
    ribbon.setAttribute("data-ribbon-copy-variant", copyKey);

    var inner = document.createElement("div");
    inner.className = RIBBON_CLASS + "-inner";

    var prize = document.createElement("span");
    prize.className = RIBBON_CLASS + "-prize";
    prize.textContent = copy.prize;
    inner.appendChild(prize);

    var sep = document.createElement("span");
    sep.className = RIBBON_CLASS + "-sep";
    sep.setAttribute("aria-hidden", "true");
    sep.textContent = "\u00b7";
    inner.appendChild(sep);

    var desktopCopy = document.createElement("span");
    desktopCopy.className = RIBBON_CLASS + "-copy-desktop";
    desktopCopy.textContent = copy.desktopCopy;
    inner.appendChild(desktopCopy);

    var mobileCopy = document.createElement("span");
    mobileCopy.className = RIBBON_CLASS + "-copy-mobile";
    mobileCopy.textContent = copy.mobileCopy;
    inner.appendChild(mobileCopy);

    var ctaUrl = new URL(CHALLENGE_URL);
    ctaUrl.searchParams.set("utm_source", "documentation");
    ctaUrl.searchParams.set("utm_medium", "docs_ribbon");
    ctaUrl.searchParams.set("utm_campaign", "lumibot_ai_trading");
    ctaUrl.searchParams.set("utm_content", "top_ribbon");

    var cta = document.createElement("a");
    cta.className = RIBBON_CLASS + "-cta";
    cta.setAttribute("data-ribbon-link", "1");
    cta.href = tagChallengeExperiment(ctaUrl, "challenge");

    var ctaDesktop = document.createElement("span");
    ctaDesktop.className = RIBBON_CLASS + "-cta-desktop";
    ctaDesktop.textContent = copy.ctaDesktop;
    cta.appendChild(ctaDesktop);

    var ctaMobile = document.createElement("span");
    ctaMobile.className = RIBBON_CLASS + "-cta-mobile";
    ctaMobile.textContent = copy.ctaMobile;
    cta.appendChild(ctaMobile);
    inner.appendChild(cta);

    var closeBtn = document.createElement("button");
    closeBtn.className = RIBBON_CLASS + "-close";
    closeBtn.setAttribute("type", "button");
    closeBtn.setAttribute("aria-label", "Dismiss announcement");
    closeBtn.textContent = "\u00d7";
    if (closeBtn.addEventListener) {
      closeBtn.addEventListener("click", function () {
        markRibbonDismissed();
        if (ribbon.parentNode) {
          ribbon.parentNode.removeChild(ribbon);
        }
      });
    }
    inner.appendChild(closeBtn);

    ribbon.appendChild(inner);
    return ribbon;
  }

  function showChallengeRibbon(arm, copyConfig) {
    if (!document.querySelector || !document.createElement || !document.body) {
      return;
    }
    var existing = document.querySelector("." + RIBBON_CLASS);
    if (arm !== "challenge" || isRibbonDismissed()) {
      if (existing && existing.parentNode) {
        existing.parentNode.removeChild(existing);
      }
      return;
    }
    if (existing) {
      return;
    }
    var ribbon = buildChallengeRibbon(copyConfig);
    var first = document.body.firstChild || (document.body.childNodes && document.body.childNodes[0]) || null;
    if (document.body.insertBefore) {
      document.body.insertBefore(ribbon, first);
    } else if (document.body.appendChild) {
      document.body.appendChild(ribbon);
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
    var ribbonCopy = arm === "challenge" ? resolveRibbonCopy(posthog, "") : null;
    try {
      if (typeof document !== "undefined" && document.querySelectorAll) {
        applyChallengeAbLinks(arm);
        showChallengeRibbon(arm, ribbonCopy);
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
  var RUN_IN_BOTSPOT_DIRECTORY_NOTE = "Open BotSpot Marketplace with a free account to run AI trading bots on paper or live. No setup.";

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
        (parsed.pathname === "/marketplace" || parsed.pathname.indexOf("/marketplace/strategy/") === 0);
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
    note.textContent = listingUrl.indexOf("/marketplace/strategy/") !== -1
      ? RUN_IN_BOTSPOT_NOTE
      : RUN_IN_BOTSPOT_DIRECTORY_NOTE;

    placeholder.appendChild(link);
    placeholder.appendChild(note);
    placeholder.setAttribute("data-experiment-arm", "button");
    placeholder.removeAttribute("hidden");
  }

  // Independent A/B/C controllers for the 3 reusable obsidian visual cards
  // (BotSpot MCP, BotSpot Cloud Hosting, and Free Weekly AI Trading Competition).
  // Each flag is read ONLY when a matching [data-ab-component="..."] node
  // exists on the page, and never alters #684550 or #708442 behavior.
  var COMPONENT_AB_ORDER = ["mcp", "hosting", "competition"];
  var COMPONENT_AB_FIELDS = ["badge", "eyebrow", "title", "copy", "cta"];

  function findComponentCards(componentName) {
    if (typeof document === "undefined" || !document.querySelectorAll) {
      return [];
    }
    var found = [];
    try {
      var byAttr = document.querySelectorAll('[data-ab-component="' + componentName + '"]');
      for (var i = 0; i < byAttr.length; i++) {
        found.push(byAttr[i]);
      }
      return found;
    } catch (error) {
      // Minimal fake DOMs in unrelated unit tests may not support [attr="val"].
    }
    try {
      var byClass = document.querySelectorAll(".lumibot-ab-" + componentName);
      for (var j = 0; j < byClass.length; j++) {
        found.push(byClass[j]);
      }
    } catch (error) {
      return [];
    }
    return found;
  }

  function findComponentFields(card, fieldName) {
    if (!card || !card.querySelectorAll) {
      return [];
    }
    var found = [];
    try {
      var nodes = card.querySelectorAll('[data-ab-field="' + fieldName + '"]');
      for (var i = 0; i < nodes.length; i++) {
        found.push(nodes[i]);
      }
    } catch (error) {
      return [];
    }
    return found;
  }

  function tagComponentCtaUrl(href, flagKey, arm) {
    if (!href) {
      return href;
    }
    try {
      var parsed = new URL(href);
      if (parsed.hostname !== "botspot.trade" && !parsed.hostname.endsWith(".botspot.trade")) {
        return href;
      }
      parsed.searchParams.set("utm_exp_flag", flagKey);
      parsed.searchParams.set("utm_exp_arm", arm);
      return parsed.toString();
    } catch (error) {
      return href;
    }
  }

  function applyComponentAbVariant(componentName, variant) {
    var config = COMPONENT_AB_CONFIG[componentName];
    if (!config || !Object.prototype.hasOwnProperty.call(config.variants, variant)) {
      return;
    }
    var cards = findComponentCards(componentName);
    if (!cards.length) {
      return;
    }
    var copyOverrides = config.variants[variant] || {};
    for (var i = 0; i < cards.length; i++) {
      var card = cards[i];
      if (card.setAttribute) {
        card.setAttribute("data-ab-active-flag", config.flag);
        card.setAttribute("data-ab-active-arm", variant);
      }
      for (var f = 0; f < COMPONENT_AB_FIELDS.length; f++) {
        var fieldName = COMPONENT_AB_FIELDS[f];
        var elements = findComponentFields(card, fieldName);
        for (var e = 0; e < elements.length; e++) {
          var el = elements[e];
          if (el.getAttribute && el.getAttribute("data-ab-default-text") === null) {
            el.setAttribute("data-ab-default-text", el.textContent || "");
          }
          var nextText = Object.prototype.hasOwnProperty.call(copyOverrides, fieldName)
            ? copyOverrides[fieldName]
            : (el.getAttribute ? el.getAttribute("data-ab-default-text") : el.textContent);
          if (typeof nextText === "string" && el.textContent !== nextText) {
            el.textContent = nextText;
          }
          if (fieldName === "cta" && el.tagName === "A") {
            if (el.setAttribute) {
              el.setAttribute("data-ab-component-cta", componentName);
              el.setAttribute("data-ab-flag", config.flag);
              el.setAttribute("data-ab-variant", variant);
            }
            var isFooterChallengeOwned =
              el.getAttribute &&
              el.getAttribute("data-footer-challenge-link") === "1" &&
              activeChallengeArm === "challenge";
            if (!isFooterChallengeOwned) {
              if (el.getAttribute && !el.getAttribute("data-ab-orig-href")) {
                el.setAttribute("data-ab-orig-href", el.href);
              }
              var baseHref = (el.getAttribute && el.getAttribute("data-ab-orig-href")) || el.href;
              var taggedHref = tagComponentCtaUrl(baseHref, config.flag, variant);
              if (taggedHref && taggedHref !== el.href) {
                el.href = taggedHref;
              }
            }
          }
        }
      }
    }
  }

  function runComponentAbExperiments(posthog) {
    if (!posthog || typeof posthog.getFeatureFlag !== "function") {
      return;
    }
    for (var i = 0; i < COMPONENT_AB_ORDER.length; i++) {
      var componentName = COMPONENT_AB_ORDER[i];
      var config = COMPONENT_AB_CONFIG[componentName];
      var cards = findComponentCards(componentName);
      if (!cards.length) {
        continue;
      }
      var variant;
      try {
        variant = posthog.getFeatureFlag(config.flag);
      } catch (error) {
        continue;
      }
      if (typeof variant === "string" && Object.prototype.hasOwnProperty.call(config.variants, variant)) {
        applyComponentAbVariant(componentName, variant);
      }
    }
  }

  if (!isProductionDocs) {
    // Local preview helper on localhost / 127.0.0.1 only. Never initializes
    // PostHog, never loads remote scripts, and never emits analytics events.
    var applyLocalPreview = function () {
      if (localRunInBotspotPreview === "button") {
        try {
          runRunInBotspotExperiment({
            getFeatureFlag: function () { return "button"; }
          });
        } catch (error) {
          // Preview errors must never break local docs inspection.
        }
      }
      if (localChallengePreview) {
        try {
          if (typeof document !== "undefined" && document.querySelectorAll) {
            applyChallengeAbLinks(localChallengePreview);
            showChallengeRibbon(
              localChallengePreview,
              localChallengePreview === "challenge"
                ? resolveRibbonCopy(null, localRibbonCopyPreview)
                : null
            );
          }
        } catch (error) {
          // Preview errors must never break local docs inspection.
        }
      }
      for (var i = 0; i < COMPONENT_AB_ORDER.length; i++) {
        var name = COMPONENT_AB_ORDER[i];
        if (localComponentPreviews[name]) {
          try {
            applyComponentAbVariant(name, localComponentPreviews[name]);
          } catch (error) {
            // Preview errors must never break local docs inspection.
          }
        }
      }
    };
    if (document.readyState === "loading" && document.addEventListener) {
      document.addEventListener("DOMContentLoaded", applyLocalPreview);
    } else {
      applyLocalPreview();
    }
    return;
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
            var inChallengeExperiment = runChallengeExperiment(posthog);
            if (!inChallengeExperiment) {
              try {
                var variant = posthog.getFeatureFlag(DESTINATION_AB_FLAG);
                applyDestinationAbLinks(variant === "test" ? "test" : "control");
              } catch (error) {
                applyDestinationAbLinks("control");
              }
            }
            try {
              runComponentAbExperiments(posthog);
            } catch (error) {
              // Component copy tests must never block the page or active experiments.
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
      var botspotClickProps = {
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
      };
      if (link.getAttribute && link.getAttribute("data-ribbon-link") === "1") {
        botspotClickProps.ribbon_copy_variant = activeRibbonCopyVariant;
      }
      var abComponent = link.getAttribute ? link.getAttribute("data-ab-component-cta") : "";
      var abFlag = link.getAttribute ? link.getAttribute("data-ab-flag") : "";
      var abVariant = link.getAttribute ? link.getAttribute("data-ab-variant") : "";
      if (!abComponent && link.closest) {
        try {
          var abHost = link.closest("[data-ab-component]");
          if (abHost && abHost.getAttribute) {
            abComponent = abHost.getAttribute("data-ab-component") || "";
            abFlag = abHost.getAttribute("data-ab-active-flag") || "";
            abVariant = abHost.getAttribute("data-ab-active-arm") || "";
          }
        } catch (error) {
          // Ignore minimal test mocks without attribute selector support.
        }
      }
      if (abComponent) {
        botspotClickProps.ab_component = abComponent;
      }
      if (abFlag) {
        botspotClickProps.ab_flag = abFlag;
      }
      if (abVariant) {
        botspotClickProps.ab_variant = abVariant;
      }
      capture("lumibot_docs_botspot_click", botspotClickProps);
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
