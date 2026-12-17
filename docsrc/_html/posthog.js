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
        full_power_mcp: {
          eyebrow: "FREE BOTSPOT MCP",
          title: "Get the full power of LumiBot inside your AI agent with BotSpot MCP",
          copy: "Give Claude, Codex, or Antigravity free market and SEC data, tracked cloud backtests on Spot Charts, live order tracking, and 1-click broker linking with zero local setup.",
          cta: "Connect Your AI Free \u2192"
        },
        free_data_claude_codex: {
          eyebrow: "FREE BOTSPOT MCP",
          title: "Add Free Market Data, Cloud Backtests & Broker Linking to Claude, Codex & Antigravity",
          copy: "One free BotSpot MCP connection unlocks institutional news and SEC filings, shareable cloud backtests, live order tracking, and 1-click broker deploy (plus Cursor, VS Code, and ChatGPT web or mobile).",
          cta: "Add Free MCP Tools \u2192"
        }
      }
    },
    hosting: {
      flag: "lumibot_docs_hosting_card_abc_v1",
      queryParam: "hosting_ab",
      variants: {
        control: {},
        easy_fast: {
          eyebrow: "BOTSPOT CLOUD HOSTING",
          title: "The Fastest, Easiest Way to Run LumiBot Strategies 24/7",
          copy: "Skip manual VPS setup, cron jobs, and broken broker logins. Launch scheduled or always-on bots in seconds with live logs, alerts, and an instant kill switch.",
          cta: "Host on BotSpot Cloud \u2192"
        },
        cheaper_scale: {
          eyebrow: "BOTSPOT CLOUD HOSTING",
          title: "Stop Overpaying for Idle Servers Just to Run a Trading Bot",
          copy: "Run scheduled LumiBot strategies on low-cost cloud infrastructure built for trading. Bring your Python code, link your broker, and monitor every fill from anywhere.",
          cta: "Start Cloud Hosting \u2192"
        }
      }
    },
    competition: {
      flag: "lumibot_docs_competition_card_abc_v1",
      queryParam: "competition_ab",
      variants: {
        control: {},
        watch_and_win: {
          badge: "FREE LIVE SHOW + $50 PRIZE",
          eyebrow: "WEEKLY AI TRADING CHALLENGE",
          title: "Watch Me Trade With AI Live, Then Beat Me for $50",
          copy: "See how I build and test real AI trading bots live each week, then enter your own bot for free. Top trader who beats me wins $50 cash.",
          bullet3: "Prize grows by $50 if nobody beats Rob",
          cta: "Claim Your Free Spot \u2192"
        },
        prize_grows: {
          badge: "$50 WEEKLY CASH PRIZE",
          eyebrow: "BEAT THE CREATOR OF LUMIBOT",
          title: "Beat the Creator of LumiBot and Win $50 Cash",
          copy: "Enter any AI or Python bot using a free practice account or your own broker. If nobody beats Rob Grzesik this week, next week's prize grows to $100.",
          bullet3: "Prize grows up to $400 if Rob stays #1",
          cta: "Challenge Rob Free \u2192"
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

  function getPageSlug(pathname) {
    var clean = String(pathname || "/")
      .replace(/^\/+/, "")
      .replace(/\/+$/, "")
      .replace(/\.html$/i, "");
    if (!clean || clean === "index") {
      return "index";
    }
    return clean;
  }

  function safeClosest(el, selector) {
    if (!el || typeof el.closest !== "function") {
      return null;
    }
    try {
      return el.closest(selector);
    } catch (error) {
      return null;
    }
  }

  function hasClass(el, className) {
    if (!el) {
      return false;
    }
    var raw = typeof el.className === "string"
      ? el.className
      : (el.getAttribute ? (el.getAttribute("class") || "") : "");
    if (!raw) {
      return false;
    }
    return (" " + raw.trim() + " ").indexOf(" " + className + " ") !== -1;
  }

  function getThemeMode() {
    try {
      var bodyTheme =
        document.body && typeof document.body.getAttribute === "function"
          ? document.body.getAttribute("data-theme")
          : "";
      if (bodyTheme === "dark") {
        return "dark";
      }
      if (bodyTheme === "light") {
        return "light";
      }
      if (
        typeof window.matchMedia === "function" &&
        window.matchMedia("(prefers-color-scheme: dark)").matches
      ) {
        return "dark";
      }
    } catch (error) {
      // Default to light in minimal DOM test sandboxes.
    }
    return "light";
  }

  function getViewportWidth() {
    var width = 0;
    try {
      if (typeof window.innerWidth === "number" && window.innerWidth > 0) {
        width = window.innerWidth;
      } else if (
        document.documentElement &&
        typeof document.documentElement.clientWidth === "number" &&
        document.documentElement.clientWidth > 0
      ) {
        width = document.documentElement.clientWidth;
      }
    } catch (error) {
      width = 0;
    }
    return width;
  }

  function isMobileRibbonViewport() {
    var width = getViewportWidth();
    return width > 0 && width <= 760;
  }

  function getViewportBucket() {
    var width = getViewportWidth();
    if (width > 0 && width <= 640) {
      return "mobile";
    }
    if (width > 0 && width <= 1024) {
      return "tablet";
    }
    return "desktop";
  }

  function getScrollDepthPct() {
    try {
      var scrollY = typeof window.scrollY === "number"
        ? window.scrollY
        : (typeof window.pageYOffset === "number"
          ? window.pageYOffset
          : (document.documentElement && typeof document.documentElement.scrollTop === "number"
            ? document.documentElement.scrollTop
            : 0));
      var viewportH = typeof window.innerHeight === "number" && window.innerHeight > 0
        ? window.innerHeight
        : (document.documentElement && typeof document.documentElement.clientHeight === "number"
          ? document.documentElement.clientHeight
          : 0);
      var docScrollH = document.documentElement && typeof document.documentElement.scrollHeight === "number"
        ? document.documentElement.scrollHeight
        : 0;
      var bodyScrollH = document.body && typeof document.body.scrollHeight === "number"
        ? document.body.scrollHeight
        : 0;
      var scrollH = Math.max(docScrollH, bodyScrollH);
      if (scrollH <= 0) {
        return 0;
      }
      var maxScroll = Math.max(0, scrollH - viewportH);
      if (maxScroll <= 0) {
        return viewportH > 0 ? 100 : 0;
      }
      var pct = Math.round((scrollY / maxScroll) * 100);
      if (pct < 0) return 0;
      if (pct > 100) return 100;
      return pct;
    } catch (error) {
      return 0;
    }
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

  function capture(name, properties, options) {
    if (!window.posthog || typeof window.posthog.capture !== "function") {
      return;
    }
    var mergedProps = Object.assign(baseProperties(), properties || {});
    if (options && typeof options === "object") {
      window.posthog.capture(name, mergedProps, options);
    } else {
      window.posthog.capture(name, mergedProps);
    }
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
    prize_grows: {
      prize: "Win $50",
      desktopCopy: "Beat Rob With a Free Practice Account \u00b7 Prize Grows to $100 if Unclaimed",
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
    observePromoImpressions();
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
  var COMPONENT_AB_FIELDS = ["badge", "eyebrow", "title", "copy", "bullet3", "cta"];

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

  var COMPONENT_DEFAULT_UTMS = {
    mcp: {
      utm_source: "documentation",
      utm_medium: "docs",
      utm_campaign: "lumibot_mcp",
      utm_content: "mcp_card"
    },
    hosting: {
      utm_source: "documentation",
      utm_medium: "docs",
      utm_campaign: "lumibot_cloud",
      utm_content: "hosting_card"
    },
    competition: {
      utm_source: "documentation",
      utm_medium: "docs",
      utm_campaign: "lumibot_ai_trading",
      utm_content: "competition_card"
    }
  };

  function ensureComponentCardUtms(href, componentName, pagePathname) {
    if (!href) {
      return href;
    }
    try {
      var parsed = new URL(href);
      if (parsed.hostname !== "botspot.trade" && !parsed.hostname.endsWith(".botspot.trade")) {
        return href;
      }
      var defaults = COMPONENT_DEFAULT_UTMS[componentName];
      if (defaults) {
        var keys = ["utm_source", "utm_medium", "utm_campaign", "utm_content"];
        for (var i = 0; i < keys.length; i++) {
          var key = keys[i];
          if (!parsed.searchParams.get(key) && defaults[key]) {
            parsed.searchParams.set(key, defaults[key]);
          }
        }
      }
      if (!parsed.searchParams.get("utm_term")) {
        parsed.searchParams.set("utm_term", getPageSlug(pagePathname || window.location.pathname));
      }
      return parsed.toString();
    } catch (error) {
      return href;
    }
  }

  function tagComponentCtaUrl(href, componentName, flagKey, arm, pagePathname) {
    if (!href) {
      return href;
    }
    try {
      var enriched = ensureComponentCardUtms(href, componentName, pagePathname);
      var parsed = new URL(enriched);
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
      var prevFlag = (card.getAttribute && card.getAttribute("data-ab-active-flag")) || "";
      var prevVariant = (card.getAttribute && card.getAttribute("data-ab-active-arm")) || "";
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
                el.setAttribute("data-ab-orig-href", el.getAttribute("data-orig-href") || el.href);
              }
              var baseHref = (el.getAttribute && el.getAttribute("data-ab-orig-href")) || el.href;
              var taggedHref = tagComponentCtaUrl(
                baseHref,
                componentName,
                config.flag,
                variant,
                window.location.pathname
              );
              if (taggedHref && taggedHref !== el.href) {
                el.href = taggedHref;
              }
            } else {
              var footerHref = ensureComponentCardUtms(
                el.href,
                componentName,
                window.location.pathname
              );
              if (footerHref && footerHref !== el.href) {
                el.href = footerHref;
              }
            }
          }
        }
      }
      if (prevFlag !== config.flag || prevVariant !== variant) {
        resetPromoDwellForElement(card);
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
      } else {
        for (var c = 0; c < cards.length; c++) {
          var ctaNodes = findComponentFields(cards[c], "cta");
          for (var j = 0; j < ctaNodes.length; j++) {
            var ctaEl = ctaNodes[j];
            if (ctaEl.tagName === "A" && ctaEl.href) {
              if (ctaEl.getAttribute && !ctaEl.getAttribute("data-ab-orig-href")) {
                ctaEl.setAttribute("data-ab-orig-href", ctaEl.getAttribute("data-orig-href") || ctaEl.href);
              }
              var fallbackHref = ensureComponentCardUtms(
                ctaEl.href,
                componentName,
                window.location.pathname
              );
              if (fallbackHref && fallbackHref !== ctaEl.href) {
                ctaEl.href = fallbackHref;
              }
            }
          }
        }
      }
    }
  }

  // Card viewability / impression telemetry via IntersectionObserver.
  // Fires lumibot_docs_promo_impression at most once per promo element per
  // pageview after staying >= 50% visible in a foreground tab for >= 500ms
  // while displaying the exact variant being credited.
  var PROMO_IMPRESSION_DWELL_MS = 500;
  var promoObserver = null;
  var promoVisibilityBound = false;
  var observedPromoElements = [];
  var visiblePromoElements = [];
  var impressedPromoElements = [];
  var pendingPromoTimers = [];

  function isDocumentHidden() {
    try {
      return Boolean(
        typeof document !== "undefined" &&
        (document.hidden === true || document.visibilityState === "hidden")
      );
    } catch (error) {
      return false;
    }
  }

  function getPromoVariantKey(el) {
    if (!el || typeof el.getAttribute !== "function") {
      return "";
    }
    if (hasClass(el, RIBBON_CLASS)) {
      return [
        "ribbon",
        el.getAttribute("data-experiment-arm") || activeChallengeArm || "",
        el.getAttribute("data-ribbon-copy-variant") || activeRibbonCopyVariant || ""
      ].join("|");
    }
    return [
      el.getAttribute("data-ab-component") || "",
      el.getAttribute("data-ab-active-flag") || "",
      el.getAttribute("data-ab-active-arm") || ""
    ].join("|");
  }

  function findPendingTimerIndex(el) {
    for (var i = 0; i < pendingPromoTimers.length; i++) {
      if (pendingPromoTimers[i].el === el) {
        return i;
      }
    }
    return -1;
  }

  function clearPendingPromoTimer(el) {
    var idx = findPendingTimerIndex(el);
    if (idx === -1) {
      return;
    }
    var timerId = pendingPromoTimers[idx].timerId;
    pendingPromoTimers.splice(idx, 1);
    var cancelTimer =
      (typeof window !== "undefined" && typeof window.clearTimeout === "function")
        ? window.clearTimeout
        : (typeof clearTimeout === "function" ? clearTimeout : null);
    if (cancelTimer) {
      try {
        cancelTimer(timerId);
      } catch (error) {
        // Ignore timer cleanup errors.
      }
    }
  }

  function clearAllPendingPromoTimers() {
    while (pendingPromoTimers.length) {
      clearPendingPromoTimer(pendingPromoTimers[0].el);
    }
  }

  function resetPromoDwellForElement(el) {
    if (!el || impressedPromoElements.indexOf(el) !== -1) {
      return;
    }
    var idx = findPendingTimerIndex(el);
    if (idx !== -1 && pendingPromoTimers[idx].variantKey !== getPromoVariantKey(el)) {
      clearPendingPromoTimer(el);
      if (visiblePromoElements.indexOf(el) !== -1 && !isDocumentHidden()) {
        schedulePromoImpression(el);
      }
    }
  }

  function handleVisibilityChange() {
    if (isDocumentHidden()) {
      clearAllPendingPromoTimers();
      return;
    }
    for (var i = 0; i < visiblePromoElements.length; i++) {
      var el = visiblePromoElements[i];
      if (impressedPromoElements.indexOf(el) === -1) {
        schedulePromoImpression(el);
      }
    }
  }

  function getCardHeadline(cardEl) {
    if (!cardEl) {
      return "";
    }
    var titles = findComponentFields(cardEl, "title");
    if (titles.length && titles[0].textContent) {
      return String(titles[0].textContent).trim().slice(0, 140);
    }
    return "";
  }

  function getCardCtaText(cardEl) {
    if (!cardEl) {
      return "";
    }
    var ctas = findComponentFields(cardEl, "cta");
    if (ctas.length && ctas[0].textContent) {
      return String(ctas[0].textContent).trim().slice(0, 120);
    }
    return "";
  }

  function queryFirstText(root, selector, maxLen) {
    if (!root || typeof root.querySelector !== "function") {
      return "";
    }
    try {
      var node = root.querySelector(selector);
      if (node && node.textContent) {
        return String(node.textContent).trim().slice(0, maxLen);
      }
    } catch (error) {
      return "";
    }
    return "";
  }

  function getRibbonVisibleHeadline(ribbonEl) {
    if (!ribbonEl) {
      return "";
    }
    var primarySel = isMobileRibbonViewport()
      ? "." + RIBBON_CLASS + "-copy-mobile"
      : "." + RIBBON_CLASS + "-copy-desktop";
    var fallbackSel = isMobileRibbonViewport()
      ? "." + RIBBON_CLASS + "-copy-desktop"
      : "." + RIBBON_CLASS + "-copy-mobile";
    return (
      queryFirstText(ribbonEl, primarySel, 140) ||
      queryFirstText(ribbonEl, fallbackSel, 140) ||
      ((ribbonEl.getAttribute && ribbonEl.getAttribute("aria-label")) || "").trim().slice(0, 140)
    );
  }

  function getRibbonVisibleCtaText(ctaEl, ribbonEl) {
    var primarySel = isMobileRibbonViewport()
      ? "." + RIBBON_CLASS + "-cta-mobile"
      : "." + RIBBON_CLASS + "-cta-desktop";
    var fallbackSel = isMobileRibbonViewport()
      ? "." + RIBBON_CLASS + "-cta-desktop"
      : "." + RIBBON_CLASS + "-cta-mobile";
    return (
      queryFirstText(ctaEl, primarySel, 120) ||
      queryFirstText(ribbonEl, primarySel, 120) ||
      queryFirstText(ctaEl, fallbackSel, 120) ||
      queryFirstText(ribbonEl, fallbackSel, 120) ||
      queryFirstText(ribbonEl || ctaEl, "." + RIBBON_CLASS + "-cta", 120) ||
      (ctaEl && ctaEl.textContent ? String(ctaEl.textContent).trim().slice(0, 120) : "")
    );
  }

  function buildPromoImpressionProps(el) {
    var abComponent = "";
    var abFlag = "";
    var abVariant = "";
    var placement = "inline_card";
    var cardHeadline = "";
    var cardCta = "";
    var extra = {};

    if (hasClass(el, RIBBON_CLASS)) {
      abComponent = "top_ribbon";
      abFlag = CHALLENGE_AB_FLAG;
      abVariant = (el.getAttribute && el.getAttribute("data-experiment-arm")) || activeChallengeArm || "challenge";
      placement = "top_ribbon";
      cardHeadline = getRibbonVisibleHeadline(el);
      cardCta = getRibbonVisibleCtaText(el, el);
      extra.ribbon_copy_variant =
        (el.getAttribute && el.getAttribute("data-ribbon-copy-variant")) || activeRibbonCopyVariant;
    } else if (hasClass(el, "lumibot-way-card") || hasClass(el, "lumibot-three-ways-card")) {
      abComponent = "three_ways";
      placement = "three_ways_grid";
      cardHeadline =
        queryFirstText(el, ".lumibot-way-title", 140) ||
        queryFirstText(el, "h3", 140);
      cardCta = queryFirstText(el, ".lumibot-way-link", 120);
    } else {
      abComponent = (el.getAttribute && el.getAttribute("data-ab-component")) || "";
      abFlag = (el.getAttribute && el.getAttribute("data-ab-active-flag")) || "";
      abVariant = (el.getAttribute && el.getAttribute("data-ab-active-arm")) || "";
      placement =
        hasClass(el, "lumibot-site-note") ||
        safeClosest(el, ".lumibot-site-note") ||
        safeClosest(el, ".lumibot-page-footer-note")
          ? "site_footer"
          : "inline_card";
      cardHeadline = getCardHeadline(el);
      cardCta = getCardCtaText(el);
    }

    return Object.assign(
      {
        ab_component: abComponent,
        ab_flag: abFlag,
        ab_variant: abVariant,
        placement: placement,
        card_headline: cardHeadline,
        card_cta: cardCta,
        page_slug: getPageSlug(window.location.pathname),
        theme_mode: getThemeMode(),
        viewport_bucket: getViewportBucket(),
        scroll_depth_pct: getScrollDepthPct()
      },
      extra
    );
  }

  function schedulePromoImpression(el) {
    if (!el || impressedPromoElements.indexOf(el) !== -1 || isDocumentHidden()) {
      return;
    }
    var variantKey = getPromoVariantKey(el);
    var existingIdx = findPendingTimerIndex(el);
    if (existingIdx !== -1) {
      if (pendingPromoTimers[existingIdx].variantKey === variantKey) {
        return;
      }
      clearPendingPromoTimer(el);
    }
    var scheduleTimer =
      (typeof window !== "undefined" && typeof window.setTimeout === "function")
        ? window.setTimeout
        : (typeof setTimeout === "function" ? setTimeout : null);
    if (!scheduleTimer) {
      return;
    }
    var timerId = scheduleTimer(function () {
      var idx = findPendingTimerIndex(el);
      if (idx !== -1) {
        pendingPromoTimers.splice(idx, 1);
      }
      if (
        impressedPromoElements.indexOf(el) !== -1 ||
        visiblePromoElements.indexOf(el) === -1 ||
        isDocumentHidden()
      ) {
        return;
      }
      if (getPromoVariantKey(el) !== variantKey) {
        schedulePromoImpression(el);
        return;
      }
      var visIdx = visiblePromoElements.indexOf(el);
      if (visIdx !== -1) {
        visiblePromoElements.splice(visIdx, 1);
      }
      impressedPromoElements.push(el);
      if (promoObserver && typeof promoObserver.unobserve === "function") {
        try {
          promoObserver.unobserve(el);
        } catch (error) {
          // Ignore unobserve failures.
        }
      }
      capture("lumibot_docs_promo_impression", buildPromoImpressionProps(el));
    }, PROMO_IMPRESSION_DWELL_MS);
    pendingPromoTimers.push({ el: el, timerId: timerId, variantKey: variantKey });
  }

  function handlePromoEntries(entries) {
    if (!entries || !entries.length) {
      return;
    }
    for (var i = 0; i < entries.length; i++) {
      var entry = entries[i];
      var target = entry && entry.target;
      if (!target || impressedPromoElements.indexOf(target) !== -1) {
        continue;
      }
      var isVisible =
        entry.isIntersecting !== false &&
        typeof entry.intersectionRatio === "number" &&
        entry.intersectionRatio >= 0.5;
      var visIdx = visiblePromoElements.indexOf(target);
      if (isVisible) {
        if (visIdx === -1) {
          visiblePromoElements.push(target);
        }
        schedulePromoImpression(target);
      } else {
        if (visIdx !== -1) {
          visiblePromoElements.splice(visIdx, 1);
        }
        clearPendingPromoTimer(target);
      }
    }
  }

  function collectPromoElements() {
    var collected = [];
    if (typeof document === "undefined" || typeof document.querySelectorAll !== "function") {
      return collected;
    }
    function addMatches(selector) {
      try {
        var list = document.querySelectorAll(selector);
        for (var i = 0; i < list.length; i++) {
          if (collected.indexOf(list[i]) === -1) {
            collected.push(list[i]);
          }
        }
      } catch (error) {
        // Minimal fake DOMs may not support every selector form.
      }
    }
    addMatches("[data-ab-component]");
    if (!collected.length) {
      for (var c = 0; c < COMPONENT_AB_ORDER.length; c++) {
        addMatches(".lumibot-ab-" + COMPONENT_AB_ORDER[c]);
      }
    }
    addMatches("." + RIBBON_CLASS);
    addMatches(".lumibot-way-card");
    addMatches(".lumibot-three-ways-card");
    return collected;
  }

  function observePromoImpressions() {
    var IO =
      (typeof window !== "undefined" && typeof window.IntersectionObserver === "function")
        ? window.IntersectionObserver
        : (typeof IntersectionObserver === "function" ? IntersectionObserver : null);
    if (!IO) {
      return;
    }
    if (!promoVisibilityBound && typeof document !== "undefined" && typeof document.addEventListener === "function") {
      promoVisibilityBound = true;
      document.addEventListener("visibilitychange", handleVisibilityChange);
    }
    if (!promoObserver) {
      try {
        promoObserver = new IO(handlePromoEntries, { threshold: [0, 0.5] });
      } catch (error) {
        promoObserver = null;
        return;
      }
    }
    var targets = collectPromoElements();
    for (var i = 0; i < targets.length; i++) {
      var el = targets[i];
      if (observedPromoElements.indexOf(el) === -1 && impressedPromoElements.indexOf(el) === -1) {
        observedPromoElements.push(el);
        try {
          promoObserver.observe(el);
        } catch (error) {
          // Ignore observe errors on detached nodes.
        }
      }
    }
  }

  window.__lumibotObservePromoImpressions = observePromoImpressions;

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
          activeChallengeArm = localChallengePreview;
          activeDestinationFlag = CHALLENGE_AB_FLAG;
          activeDestinationArm = localChallengePreview;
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
        observePromoImpressions();
        if (document.readyState === "loading" && document.addEventListener) {
          document.addEventListener("DOMContentLoaded", observePromoImpressions);
        }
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
            observePromoImpressions();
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
    if (safeClosest(link, ".lumibot-start-routes")) {
      if (link.hash === "#first-ai-strategy") route = "ai_native";
      else if (link.hash === "#first-python-backtest") route = "python_backtest";
      else if (link.hash === "#first-hybrid-strategy") route = "hybrid";
      else if (link.pathname.endsWith("/agents_quickstart.html")) route = "ai_agent";
      else if (link.pathname.endsWith("/agents_examples.html")) route = "ai_examples";
      else if (link.pathname.endsWith("/examples.html")) route = "python_examples";
      else if (link.pathname.endsWith("/agents_example_ai_iron_condor.html")) route = "options";
    } else if (safeClosest(link, ".lumibot-partnership-route")) {
      route = "partnership";
    }
    if (typeof link.getAttribute === "function" && link.getAttribute("data-run-in-botspot") === "1") {
      capture("lumibot_docs_run_in_botspot_click", {
        listing_url: link.getAttribute("data-listing-url") || "",
        page_path: window.location.pathname,
        arm: "button"
      }, { transport: "sendBeacon" });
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
      var isFooterCloudLink =
        typeof link.getAttribute === "function" && link.getAttribute("data-footer-cloud-link") === "1";
      var isMarkedComponentCta =
        typeof link.getAttribute === "function" &&
        (link.getAttribute("data-ab-field") === "cta" || Boolean(link.getAttribute("data-ab-component-cta")));
      var abComponent =
        isMarkedComponentCta && typeof link.getAttribute === "function"
          ? (link.getAttribute("data-ab-component-cta") || "")
          : "";
      var abFlag =
        isMarkedComponentCta && typeof link.getAttribute === "function"
          ? (link.getAttribute("data-ab-flag") || "")
          : "";
      var abVariant =
        isMarkedComponentCta && typeof link.getAttribute === "function"
          ? (link.getAttribute("data-ab-variant") || "")
          : "";
      var abHost = safeClosest(link, "[data-ab-component]");
      if (isMarkedComponentCta && abHost && typeof abHost.getAttribute === "function") {
        if (!abComponent) {
          abComponent = abHost.getAttribute("data-ab-component") || "";
        }
        if (!abFlag) {
          abFlag = abHost.getAttribute("data-ab-active-flag") || "";
        }
        if (!abVariant) {
          abVariant = abHost.getAttribute("data-ab-active-arm") || "";
        }
      }
      // Click-time UTM fallback: even before PostHog flags resolve, stamp clean
      // card UTMs and page_slug (utm_term) onto marked outbound component CTAs.
      if (isMarkedComponentCta && abComponent) {
        var enrichedHref = ensureComponentCardUtms(href, abComponent, window.location.pathname);
        if (enrichedHref && enrichedHref !== href) {
          href = enrichedHref;
          try {
            link.href = enrichedHref;
          } catch (error) {
            // Read-only mock anchors still report enriched href in telemetry.
          }
        }
      }
      var linkParams;
      try {
        linkParams = new URL(href).searchParams;
      } catch (error) {
        linkParams = new URLSearchParams(link.search || "");
      }
      var utmSource = linkParams.get("utm_source") || "";
      var utmMedium = linkParams.get("utm_medium") || "";
      var utmCampaign = linkParams.get("utm_campaign") || "";
      var utmContent = linkParams.get("utm_content") || "";
      var utmTerm = linkParams.get("utm_term") || "";

      var destination = link.pathname.startsWith("/challenges") ? "challenge" :
        link.pathname.startsWith("/courses/ai-trading-bootcamp") ? "bootcamp" :
        link.pathname.startsWith("/marketplace") ? "marketplace" :
        (abComponent === "hosting" || isFooterCloudLink || utmContent === "hosting_card" || utmCampaign === "lumibot_cloud") ? "hosting" :
        (abComponent === "mcp" || link.pathname === "/agents") ? "mcp" : "other";

      var isRibbonLink = typeof link.getAttribute === "function" && link.getAttribute("data-ribbon-link") === "1";
      var isRunLink = typeof link.getAttribute === "function" && link.getAttribute("data-run-in-botspot") === "1";
      var isFooterLink =
        (typeof link.getAttribute === "function" && link.getAttribute("data-footer-challenge-link") === "1") ||
        isFooterCloudLink ||
        Boolean(safeClosest(link, ".lumibot-site-note")) ||
        Boolean(safeClosest(link, ".lumibot-page-footer-note"));
      var placement = isRibbonLink ? "top_ribbon" :
        isRunLink ? "run_in_botspot" :
        isFooterLink ? "site_footer" :
        (abHost || safeClosest(link, ".lumibot-hero-card") || safeClosest(link, ".lumibot-banner-card") || safeClosest(link, ".botspot-mcp-callout")) ? "inline_card" :
        (safeClosest(link, ".sidebar-tree") || safeClosest(link, ".sidebar-drawer") || safeClosest(link, "aside.sidebar-drawer")) ? "sidebar" :
        "body_link";

      var ribbonHost = isRibbonLink ? safeClosest(link, "." + RIBBON_CLASS) : null;
      var cardHeadline = isRibbonLink
        ? getRibbonVisibleHeadline(ribbonHost)
        : ((isMarkedComponentCta && abHost) ? getCardHeadline(abHost) : "");
      var linkText = isRibbonLink
        ? getRibbonVisibleCtaText(link, ribbonHost)
        : (link.textContent || "").trim().slice(0, 120);
      var botspotClickProps = {
        link_text: linkText,
        link_href: href,
        link_path: link.pathname || "",
        destination: destination,
        page_slug: getPageSlug(window.location.pathname),
        placement: placement,
        card_headline: cardHeadline,
        theme_mode: getThemeMode(),
        viewport_bucket: getViewportBucket(),
        scroll_depth_pct: getScrollDepthPct(),
        link_utm_source: utmSource,
        link_utm_medium: utmMedium,
        link_utm_campaign: utmCampaign,
        link_utm_content: utmContent,
        link_utm_term: utmTerm,
        destination_ab_flag: activeDestinationFlag,
        destination_ab_arm: activeDestinationArm
      };
      if (isRibbonLink) {
        botspotClickProps.ribbon_copy_variant = activeRibbonCopyVariant;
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
      capture("lumibot_docs_botspot_click", botspotClickProps, { transport: "sendBeacon" });
      return;
    }

    if (link.hostname && link.hostname !== window.location.hostname) {
      capture("lumibot_docs_outbound_click", {
        link_text: (link.textContent || "").trim().slice(0, 120),
        link_href: href,
        link_host: link.hostname
      }, { transport: "sendBeacon" });
    }
  });
})();
