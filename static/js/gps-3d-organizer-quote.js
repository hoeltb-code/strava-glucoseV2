(() => {
  const form = document.getElementById('organizer-quote-form');
  if (!form) return;
  const status = document.getElementById('organizer-quote-status');
  const button = form.querySelector('button[type="submit"]');
  const container = document.getElementById('organizer-quote-turnstile');
  let widgetId = null, token = '', submitting = false, challengeError = false;
  button.disabled = true;

  function challengeUnavailable(message) {
    token = '';
    button.disabled = true;
    if (!submitting) {
      challengeError = true;
      status.hidden = false;
      status.classList.add('is-error');
      status.textContent = message;
    }
  }

  window.onOrganizerQuoteTurnstileLoad = () => {
    if (!container || widgetId !== null || !window.turnstile) return;
    widgetId = window.turnstile.render(container, {
      sitekey: container.dataset.sitekey,
      action: 'organizer_quote',
      size: 'flexible',
      callback: value => {
        token = value;
        button.disabled = submitting || !token;
        if (token && challengeError && !submitting) {
          status.hidden = true;
          status.classList.remove('is-error');
          challengeError = false;
        }
      },
      'expired-callback': () => challengeUnavailable('La vérification anti-robot a expiré. Veuillez la renouveler avant l’envoi.'),
      'error-callback': () => challengeUnavailable('La vérification anti-robot est indisponible. Réessayez ou rechargez la page.'),
    });
  };
  if (window.turnstile) window.onOrganizerQuoteTurnstileLoad();

  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (submitting) return;
    if (!token || widgetId === null) {
      challengeUnavailable('Validez la vérification anti-robot avant l’envoi. Si elle ne s’affiche pas, rechargez la page.');
      return;
    }
    const data = new FormData(form);
    data.set('cf-turnstile-response', token);
    submitting = true;
    challengeError = false;
    button.disabled = true;
    status.hidden = false;
    status.classList.remove('is-error');
    status.textContent = 'Envoi en cours…';
    try {
      const response = await fetch(form.action, {method: 'POST', body: data, cache: 'no-store', credentials: 'same-origin'});
      const result = await response.json();
      if (!response.ok || !result.sent) throw Error(result.detail || 'L’envoi a échoué. Réessayez plus tard.');
      form.reset();
      status.textContent = 'Votre demande a bien été envoyée. Nous vous recontacterons à l’adresse indiquée.';
    } catch (error) {
      status.classList.add('is-error');
      status.textContent = error instanceof Error ? error.message : 'L’envoi a échoué. Réessayez plus tard.';
    } finally {
      // Every attempt needs a fresh, single-use token for this exact widget.
      token = '';
      submitting = false;
      button.disabled = true;
      if (window.turnstile && widgetId !== null) window.turnstile.reset(widgetId);
    }
  });
})();
