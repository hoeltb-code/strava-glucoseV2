(() => {
  const form = document.getElementById('organizer-quote-form');
  if (!form) return;
  const status = document.getElementById('organizer-quote-status');
  const button = form.querySelector('button[type="submit"]');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (button.disabled) return;
    const data = new FormData(form);
    status.hidden = false;
    status.classList.remove('is-error');
    if (!data.get('cf-turnstile-response')) {
      status.classList.add('is-error');
      status.textContent = 'Validez la vérification anti-robot avant l’envoi. Si elle ne s’affiche pas, rechargez la page.';
      return;
    }
    button.disabled = true;
    status.textContent = 'Envoi en cours…';
    try {
      const response = await fetch(form.action, {method: 'POST', body: data, cache: 'no-store'});
      const result = await response.json();
      if (!response.ok || !result.sent) throw Error(result.detail || 'L’envoi a échoué. Réessayez plus tard.');
      form.reset();
      status.textContent = 'Votre demande a bien été envoyée. Nous vous recontacterons à l’adresse indiquée.';
    } catch (error) {
      status.classList.add('is-error');
      status.textContent = error instanceof Error ? error.message : 'L’envoi a échoué. Réessayez plus tard.';
    } finally {
      if (window.turnstile) window.turnstile.reset();
      button.disabled = false;
    }
  });
})();
