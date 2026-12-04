// Apply the saved theme before the app and its styles load to avoid a light flash.
(() => {
  let theme;
  try { theme = localStorage.getItem('autoresearch:theme'); } catch { /* Storage may be unavailable. */ }
  if (theme !== 'light' && theme !== 'dark') {
    theme = window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  }
  document.documentElement.dataset.theme = theme;
  document.documentElement.style.colorScheme = theme;
})();
