// Read the post cards X has rendered on the page (search results or a thread). Only what is on screen is
// read: no requests are made. Returns one object per card; collectors/x/cards.py turns them into CSV rows.
() => {
  const text = node => node ? node.innerText : '';
  // Emoji are <img alt="..."> inside the text; put their characters back where they stand.
  const richText = node => {
    if (!node) return '';
    if (!node.querySelector('img[alt]')) return text(node);
    const clone = node.cloneNode(true);
    clone.querySelectorAll('img[alt]').forEach(img => img.replaceWith(document.createTextNode(img.alt)));
    const holder = document.createElement('div');
    const style = getComputedStyle(node);
    holder.style.cssText = 'position:fixed;left:-100000px;top:0;opacity:0;pointer-events:none';
    holder.style.width = `${node.getBoundingClientRect().width}px`;
    holder.style.font = style.font;
    holder.style.whiteSpace = style.whiteSpace;
    holder.appendChild(clone);
    document.body.appendChild(holder);
    try { return clone.innerText; } finally { holder.remove(); }
  };
  // A thread page ends with "Discover more": posts X recommends, not replies. Cards after it are marked.
  const discover = Array.from(document.querySelectorAll('h2, [role="heading"]'))
    .find(node => /^\s*discover more\s*$/i.test(node.innerText || ''));
  return Array.from(document.querySelectorAll(
    'article[data-testid="tweet"], main article:has(a[href*="/status/"])'
  )).map(card => {
    const quotes = Array.from(card.querySelectorAll('[data-testid="quoteTweet"], div[role="link"]'))
      .filter(n => n.matches('[data-testid="quoteTweet"]') ||
        (n.querySelector('[data-testid="tweetText"]') && n.querySelector('[data-testid="User-Name"]')));
    // The card's own elements, not those of a quoted post inside it.
    const own = selector => Array.from(card.querySelectorAll(selector)).filter(
      node => node.closest('article') === card && !quotes.some(q => q.contains(node)));
    const first = selector => own(selector)[0];
    const time = first('a[href*="/status/"] time');
    const link = time?.closest('a');
    const match = link ? new URL(link.getAttribute('href'), 'https://x.com').pathname.match(/^\/([^/]+)\/status\/(\d+)/) : null;
    // "Replying to" and "Ad" are labels of X's own, outside the author's text and name.
    const labels = [];
    const walker = document.createTreeWalker(card, NodeFilter.SHOW_TEXT);
    let node;
    while ((node = walker.nextNode())) {
      if (!node.parentElement?.closest('[data-testid="tweetText"], [data-testid="User-Name"]') &&
          !quotes.some(q => q.contains(node))) labels.push(node.textContent.trim());
    }
    const outside = labels.filter(Boolean).join('\n');
    const metric = name => {
      const found = first(`[data-testid="${name}"]`);
      return found ? (text(found).trim() || found.getAttribute('aria-label') || '0') : '';
    };
    const analytics = first('a[href$="/analytics"]');
    const postText = first('[data-testid="tweetText"]');
    const userText = text(first('[data-testid="User-Name"]')).split('\n').map(s => s.trim()).filter(Boolean);
    const quoteLink = quotes[0]?.querySelector('a[href*="/status/"]');
    const video = first('video');
    // A source can already be in the markup even when the video download is skipped.
    const videoUrl = video && [video.currentSrc, video.src, ...Array.from(video.querySelectorAll('source[src]'), s => s.src)]
      .find(src => /^https?:/.test(src));
    return {
      post_id: match?.[2] || '', username: match?.[1] || '', display_name: userText[0] || '',
      posted_at: time?.getAttribute('datetime') || '',
      text: richText(postText), language: postText?.getAttribute('lang') || '',
      replies: metric('reply'), reposts: metric('retweet') || metric('unretweet'),
      likes: metric('like') || metric('unlike'), bookmarks: metric('bookmark'),
      views: analytics ? (text(analytics).trim() || analytics.getAttribute('aria-label') || '') : '',
      is_reply: /^Replying to\b/m.test(outside),
      is_repost: /\breposted\b/i.test(text(first('[data-testid="socialContext"]'))),
      is_promoted: !!card.querySelector('[data-testid="promotedIndicator"]') || /^(Promoted|Ad)$/m.test(outside),
      quoted_post_url: quoteLink?.href || '',
      truncated: !!first('[data-testid="tweet-text-show-more-link"]'),
      images: own('[data-testid="tweetPhoto"] img').map(img => img.currentSrc || img.src).filter(Boolean),
      video: videoUrl || (video ? 'video' : ''),
      after_discover_more: !!(discover && (discover.compareDocumentPosition(card) & Node.DOCUMENT_POSITION_FOLLOWING)),
    };
  });
}
