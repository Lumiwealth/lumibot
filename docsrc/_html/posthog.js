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

  var localChallengePreview = isLocalPreview ? getParam("challenge_ab") : "";
  if (localChallengePreview !== "control" && localChallengePreview !== "challenge") {
    localChallengePreview = "";
  }
  var localRunInBotspotPreview =
    isLocalPreview && getParam("run_in_botspot") === "button" ? "button" : "";

  if (!isProductionDocs && !localChallengePreview && !localRunInBotspotPreview) {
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

  function isSingleAiExamplePage(pathname) {
    var path = String(pathname || "");
    return /\/agents_example_[^/]+\.html$/i.test(path);
  }

  function findMainArticle() {
    if (typeof document === "undefined" || !document.querySelector) {
      return null;
    }
    var main = null;
    try {
      main = document.querySelector('article[role="main"]');
    } catch (error) {
      main = null;
    }
    return main || document.querySelector("article");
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
        anchor.getAttribute("data-trailer-link") === "1" ||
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
  var BOOTCAMP_URL = "https://botspot.trade/courses/ai-trading-bootcamp";
  var TRAILER_EMBED_URL = "https://www.youtube-nocookie.com/embed/FitcOYOth4k?rel=0&modestbranding=1&playsinline=1";
  var CHALLENGE_REPLAY_EMBED_URL = "https://www.youtube.com/embed/iLnG8AQvjLM?autoplay=1&rel=0";
  var TRAILER_CLASS = "lumibot-bootcamp-trailer";
  var RIBBON_CLASS = "lumibot-challenge-ribbon";
  var RIBBON_DISMISS_KEY = "lumibot_challenge_ribbon_dismissed_v1";
  var TRAILER_EMBED_AUTOPLAY_URL = TRAILER_EMBED_URL + "&autoplay=1";
  var CHALLENGE_EXPANDED_PAGES = {
    "/botspot_mcp.html": true,
    "/examples.html": true,
    "/deployment.html": true,
    "/strategy_run_modes.html": true,
    "/backtesting.html": true,
    "/backtesting.polygon.html": true,
    "/brokers.schwab.html": true,
    "/brokers.html": true,
    "/getting_started.html": true,
    "/agents.html": true,
    "/agents_quickstart.html": true,
    "/agents_examples.html": true,
    "/claude_code_codex_cursor.html": true
  };
  var TRAILER_COPY = {
    control: {
      eyebrow: "AI TRADING BOOTCAMP",
      title: "AI Trading Bootcamp Trailer",
      text: "Watch the AI Trading Bootcamp trailer and see how traders build, backtest, and deploy bots.",
      link: "See the Bootcamp",
      url: BOOTCAMP_URL,
      utmSource: "documentation",
      utmMedium: "docs",
      utmCampaign: "lumibot_ai_trading",
      utmContent: "trailer",
      poster: "lumibot-bootcamp-trailer-poster.webp",
      posterAlt: "AI Trading Bootcamp live with Rob Grzesik",
      playLabel: "Watch Trailer",
      videoId: "FitcOYOth4k",
      embedUrl: TRAILER_EMBED_AUTOPLAY_URL,
      iframeTitle: "AI Trading Bootcamp trailer"
    },
    challenge: {
      eyebrow: "FREE WEEKLY AI TRADING CHALLENGE",
      title: "Watch Last Week's AI Trading Challenge Replay",
      text: "See how Rob Grzesik (creator of LumiBot) runs AI trading bots and backtests, then join next week's free 1-week AI Trading Competition (Win $50).",
      link: "Join Free",
      url: CHALLENGE_URL,
      utmSource: "lumibot_docs",
      utmMedium: "docs_video_card",
      utmCampaign: "ai_trading_challenge",
      utmContent: "trailer",
      poster: "lumibot-challenge-replay-poster.jpg",
      posterAlt: "Rob Grzesik AI Trading Challenge replay thumbnail",
      playLabel: "Watch Replay (53 min)",
      videoId: "iLnG8AQvjLM",
      embedUrl: CHALLENGE_REPLAY_EMBED_URL,
      iframeTitle: "AI Trading Challenge Replay: Codex Oil Dashboard, Bitcoin Paper Trade & Backtest"
    }
  };
  var CHALLENGE_TOPIC_VIDEOS = {
    mcp: {
      title: "Watch: Use Claude to Research a Stock and Drive Charts Live",
      text: "See how Rob Grzesik (creator of LumiBot) connects Claude to live market research and charts, then join next week's free AI Trading Challenge (Win $50).",
      poster: "lumibot-video-mcp.jpg",
      posterAlt: "Rob Grzesik using Claude to research a stock live",
      playLabel: "Watch Walkthrough (124 min)",
      videoId: "AUhMDgN77RU",
      embedUrl: "https://www.youtube.com/embed/AUhMDgN77RU?autoplay=1&rel=0",
      iframeTitle: "Use Claude to Research a Stock and Drive TradingView, Live"
    },
    options: {
      title: "Watch: AI Tests 0DTE Options Spreads Across 150 Backtests",
      text: "See how Rob Grzesik (creator of LumiBot) tests AI options spreads across 150 backtests, then join next week's free AI Trading Challenge (Win $50).",
      poster: "lumibot-video-options.jpg",
      posterAlt: "Rob Grzesik testing 0DTE options spreads with AI",
      playLabel: "Watch Walkthrough (85 min)",
      videoId: "1s6BzabzdLw",
      embedUrl: "https://www.youtube.com/embed/1s6BzabzdLw?autoplay=1&rel=0",
      iframeTitle: "Can AI Fix a 0DTE Put Spread's Big Loss Days? 150 Backtests on BotSpot"
    },
    crypto: {
      title: "Watch: Getting Started With Crypto Trading Bots",
      text: "See how Rob Grzesik (creator of LumiBot) walks through algorithmic crypto trading, then join next week's free AI Trading Challenge (Win $50).",
      poster: "lumibot-video-crypto.jpg",
      posterAlt: "Rob Grzesik getting started with algorithmic crypto trading",
      playLabel: "Watch Walkthrough (110 min)",
      videoId: "HOUgo2ase2M",
      embedUrl: "https://www.youtube.com/embed/HOUgo2ase2M?autoplay=1&rel=0",
      iframeTitle: "Getting Started with Crypto Trading Using Algorithms"
    },
    brokers: {
      title: "Watch: Build a Claude Trading Bot and Run It Live",
      text: "See how Rob Grzesik (creator of LumiBot) builds an AI trading bot and runs it with real money, then join next week's free AI Trading Challenge (Win $50).",
      poster: "lumibot-video-brokers.jpg",
      posterAlt: "Rob Grzesik building a Claude trading bot and running it live",
      playLabel: "Watch Walkthrough (132 min)",
      videoId: "oBj86S5perc",
      embedUrl: "https://www.youtube.com/embed/oBj86S5perc?autoplay=1&rel=0",
      iframeTitle: "Watch Me Build a Claude Trading Bot, Then Run It With Real Money"
    },
    agents: {
      title: "Watch: Fast AI Decisions and a Live SPY Backtest Audit",
      text: "See how Rob Grzesik (creator of LumiBot) audits an AI trading agent backtest, then join next week's free AI Trading Challenge (Win $50).",
      poster: "lumibot-video-agents.jpg",
      posterAlt: "Rob Grzesik auditing fast AI trading decisions and a SPY backtest",
      playLabel: "Watch Walkthrough (62 min)",
      videoId: "agMDMZWOhvk",
      embedUrl: "https://www.youtube.com/embed/agMDMZWOhvk?autoplay=1&rel=0",
      iframeTitle: "AI Trading Lab: Fast AI Decisions and a SPY Backtest Audit"
    }
  };

  function normalizedDocsPath(pathname) {
    var path = String(pathname || "/").split("?")[0].split("#")[0];
    if (!path || path.charAt(0) !== "/") {
      path = "/" + path;
    }
    return path.toLowerCase();
  }

  function isChallengeExpandedPage(pathname) {
    var path = normalizedDocsPath(pathname);
    return Boolean(CHALLENGE_EXPANDED_PAGES[path]) || isSingleAiExamplePage(path);
  }

  function challengeTrailerUtmContent(pathname) {
    var path = normalizedDocsPath(pathname);
    if (path === "/" || path === "/index.html") {
      return "trailer";
    }
    var slug = path.replace(/^\/+/, "").replace(/\.html$/i, "").replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
    return slug ? "trailer_" + slug : "trailer";
  }

  function resolveTrailerCopy(arm, pathname) {
    if (arm !== "challenge") {
      return TRAILER_COPY.control;
    }
    var path = normalizedDocsPath(pathname);
    var topic = null;
    if (path === "/botspot_mcp.html" || path === "/claude_code_codex_cursor.html") {
      topic = CHALLENGE_TOPIC_VIDEOS.mcp;
    } else if (/0dte|options|credit_spread|iron_condor/.test(path)) {
      topic = CHALLENGE_TOPIC_VIDEOS.options;
    } else if (/ccxt|crypto|coinbase|kraken|bitunix|binance|bybit|okx|kucoin|hyperliquid|bitget|deribit|phemex|dydx/.test(path)) {
      topic = CHALLENGE_TOPIC_VIDEOS.crypto;
    } else if (/^\/brokers(?:\.|\/|$)/.test(path) || path === "/brokers.html" || path === "/deployment.html" || path === "/strategy_run_modes.html") {
      topic = CHALLENGE_TOPIC_VIDEOS.brokers;
    } else if (path === "/agents.html" || path === "/agents_quickstart.html" || path === "/agents_examples.html" || isSingleAiExamplePage(path)) {
      topic = CHALLENGE_TOPIC_VIDEOS.agents;
    }
    return Object.assign({}, TRAILER_COPY.challenge, topic || {}, {
      utmContent: challengeTrailerUtmContent(path)
    });
  }

  function resolveStaticAssetUrl(filename) {
    if (typeof document !== "undefined" && document.querySelectorAll) {
      var scripts = document.querySelectorAll("script");
      for (var i = 0; i < scripts.length; i++) {
        var src = scripts[i].getAttribute("src") || "";
        var match = src.match(/^(.*\/)?posthog\.js(?:\?.*)?$/);
        if (match) {
          return (match[1] || "_static/") + filename;
        }
      }
    }
    return "_static/" + filename;
  }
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
        anchor.getAttribute("data-trailer-link") === "1" ||
        anchor.getAttribute("data-ribbon-link") === "1" ||
        isRunInBotspotLink(anchor)
      ) {
        continue;
      }
      if (!anchor.getAttribute("data-orig-href")) {
        anchor.setAttribute("data-orig-href", anchor.href);
      }
      var originalHref = anchor.getAttribute("data-orig-href") || anchor.href;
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

  function buildChallengeRibbon() {
    var ribbon = document.createElement("div");
    ribbon.className = RIBBON_CLASS;
    ribbon.setAttribute("role", "region");
    ribbon.setAttribute("aria-label", "Free 1-Week AI Trading Competition");
    ribbon.setAttribute("data-experiment-arm", "challenge");

    var inner = document.createElement("div");
    inner.className = RIBBON_CLASS + "-inner";

    var badge = document.createElement("span");
    badge.className = RIBBON_CLASS + "-badge";
    badge.textContent = "WIN $50";
    inner.appendChild(badge);

    var desktopCopy = document.createElement("span");
    desktopCopy.className = RIBBON_CLASS + "-copy-desktop";
    desktopCopy.textContent = "Free 1-Week AI Trading Competition \u00b7 Beat Rob with AI \u00b7 Thu 8 PM ET";
    inner.appendChild(desktopCopy);

    var mobileCopy = document.createElement("span");
    mobileCopy.className = RIBBON_CLASS + "-copy-mobile";
    mobileCopy.textContent = "AI Trading Competition";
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
    ctaDesktop.textContent = "Join Free";
    cta.appendChild(ctaDesktop);

    var ctaMobile = document.createElement("span");
    ctaMobile.className = RIBBON_CLASS + "-cta-mobile";
    ctaMobile.textContent = "Join Free";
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

  function showChallengeRibbon(arm) {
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
    var ribbon = buildChallengeRibbon();
    var first = document.body.firstChild || (document.body.childNodes && document.body.childNodes[0]) || null;
    if (document.body.insertBefore) {
      document.body.insertBefore(ribbon, first);
    } else if (document.body.appendChild) {
      document.body.appendChild(ribbon);
    }
  }

  function buildBootcampTrailer(arm) {
    var copy = resolveTrailerCopy(arm, window.location.pathname);
    var block = document.createElement("div");
    block.className = TRAILER_CLASS;
    block.setAttribute("data-experiment-arm", arm);
    if (copy.videoId) {
      block.setAttribute("data-video-id", copy.videoId);
    }

    var header = document.createElement("div");
    header.className = TRAILER_CLASS + "-header";
    var eyebrow = document.createElement("div");
    eyebrow.className = TRAILER_CLASS + "-eyebrow";
    eyebrow.textContent = copy.eyebrow;
    var heading = document.createElement("div");
    heading.className = TRAILER_CLASS + "-title";
    heading.textContent = copy.title;
    header.appendChild(eyebrow);
    header.appendChild(heading);
    block.appendChild(header);

    var frame = document.createElement("div");
    frame.className = TRAILER_CLASS + "-frame";

    var posterButton = document.createElement("button");
    posterButton.className = TRAILER_CLASS + "-poster";
    posterButton.setAttribute("type", "button");
    posterButton.setAttribute("data-trailer-play", "1");
    posterButton.setAttribute("data-embed-src", copy.embedUrl);
    posterButton.setAttribute("aria-label", copy.playLabel + ": " + copy.title);

    var posterImg = document.createElement("img");
    posterImg.className = TRAILER_CLASS + "-poster-img";
    posterImg.setAttribute("src", resolveStaticAssetUrl(copy.poster));
    posterImg.setAttribute("alt", copy.posterAlt);
    posterImg.setAttribute("loading", "eager");
    posterButton.appendChild(posterImg);

    var scrim = document.createElement("span");
    scrim.className = TRAILER_CLASS + "-scrim";
    scrim.setAttribute("aria-hidden", "true");
    posterButton.appendChild(scrim);

    var playPill = document.createElement("span");
    playPill.className = TRAILER_CLASS + "-play-pill";
    playPill.setAttribute("aria-hidden", "true");
    playPill.textContent = "\u25B6 " + copy.playLabel;
    posterButton.appendChild(playPill);

    posterButton.addEventListener("click", function () {
      var iframe = document.createElement("iframe");
      iframe.setAttribute("title", copy.iframeTitle);
      iframe.setAttribute("loading", "eager");
      iframe.setAttribute("allow", "accelerometer; autoplay; clipboard-write; encrypted-media; gyroscope; picture-in-picture; web-share");
      iframe.setAttribute("allowfullscreen", "");
      iframe.setAttribute("referrerpolicy", "strict-origin-when-cross-origin");
      iframe.setAttribute("src", copy.embedUrl);
      while (frame.firstChild) {
        frame.removeChild(frame.firstChild);
      }
      frame.appendChild(iframe);
    });

    frame.appendChild(posterButton);
    block.appendChild(frame);

    var linkUrl = new URL(copy.url);
    linkUrl.searchParams.set("utm_source", copy.utmSource);
    linkUrl.searchParams.set("utm_medium", copy.utmMedium);
    linkUrl.searchParams.set("utm_campaign", copy.utmCampaign);
    linkUrl.searchParams.set("utm_content", copy.utmContent);
    var link = document.createElement("a");
    link.className = TRAILER_CLASS + "-cta";
    link.setAttribute("data-trailer-link", "1");
    link.href = tagChallengeExperiment(linkUrl, arm);
    link.textContent = copy.link;

    var footer = document.createElement("div");
    footer.className = TRAILER_CLASS + "-footer";
    var text = document.createElement("p");
    text.className = TRAILER_CLASS + "-text";
    text.textContent = copy.text;
    footer.appendChild(text);
    footer.appendChild(link);
    block.appendChild(footer);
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
    var article = findMainArticle();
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

  function findExpandedTrailerSpot() {
    var article = findMainArticle();
    if (!article) {
      return null;
    }
    var viewportBottom = window.innerHeight || 0;
    var headings = article.querySelectorAll("h2");
    if (!headings.length) {
      headings = article.querySelectorAll("h3");
    }
    for (var i = 0; i < headings.length; i++) {
      if (headings[i].getBoundingClientRect().top > viewportBottom) {
        var parent = headings[i].parentNode;
        var target = parent && parent.tagName === "SECTION" ? parent : headings[i];
        return { parent: target.parentNode, before: target };
      }
    }
    return { parent: article, before: null };
  }

  function showBootcampTrailer(arm) {
    if (!document.querySelector || !document.createElement) {
      return;
    }
    // Once per page: on pages with the shared BotSpot MCP callout
    // (docsrc/_snippets/botspot_mcp_callout.rst), calmly at the bottom of
    // individual AI example pages (agents_example_*.html) without colliding
    // with .botspot-run-in-botspot, and in the challenge arm on high-traffic
    // non-homepage docs pages that lack a shared MCP callout.
    var existing = document.querySelector("." + TRAILER_CLASS);
    if (existing) {
      if (existing.getAttribute("data-experiment-arm") !== arm) {
        // Same spot, new copy: nothing else on the page moves.
        if (existing.parentNode && existing.parentNode.insertBefore) {
          existing.parentNode.insertBefore(buildBootcampTrailer(arm), existing);
          existing.parentNode.removeChild(existing);
        }
      }
      return;
    }
    var callout = document.querySelector(".botspot-mcp-callout");
    var spot = null;
    if (callout && callout.parentNode) {
      spot = findTrailerSpot(callout);
    } else if (isSingleAiExamplePage(window.location.pathname)) {
      var article = findMainArticle();
      if (article) {
        spot = { parent: article, before: null };
      }
    } else if (arm === "challenge" && isChallengeExpandedPage(window.location.pathname)) {
      spot = findExpandedTrailerSpot();
    }
    if (spot && spot.parent) {
      var card = buildBootcampTrailer(arm);
      if (spot.before == null) {
        spot.parent.appendChild(card);
      } else {
        spot.parent.insertBefore(card, spot.before);
      }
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
        showChallengeRibbon(arm);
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
            showChallengeRibbon(localChallengePreview);
            showBootcampTrailer(localChallengePreview);
          }
        } catch (error) {
          // Preview errors must never break local docs inspection.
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
