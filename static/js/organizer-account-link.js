const field = document.getElementById('organizer-link-token');
const token = window.location.hash.slice(1);
if (field && /^[A-Za-z0-9_-]{43}$/.test(token)) {
  field.value = token;
  history.replaceState(null, '', window.location.pathname);
}
