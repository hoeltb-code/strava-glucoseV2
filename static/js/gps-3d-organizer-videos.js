document.querySelectorAll('.organizer-video-button').forEach(button => {
  button.addEventListener('click', () => {
    const player = document.createElement('iframe');
    player.className = 'organizer-video-player';
    player.title = button.getAttribute('aria-label');
    player.referrerPolicy = 'strict-origin-when-cross-origin';
    player.allowFullscreen = true;
    const post = button.dataset.post;
    if (post) {
      player.scrolling = 'no';
      player.src = `https://www.instagram.com/p/${post}/embed/`;
    } else {
      player.allow = 'autoplay; encrypted-media; picture-in-picture';
      player.src = 'https://www.youtube-nocookie.com/embed/5uH6hxPv7_M?autoplay=1&playsinline=1&rel=0';
    }
    button.replaceWith(player);
    player.focus({preventScroll: true});
  }, {once: true});
});
