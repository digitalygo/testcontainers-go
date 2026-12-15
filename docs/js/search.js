(() => {
    const toggle = document.getElementById('__search');
    const trigger = document.querySelector('.tc-search__trigger');
    const search = document.querySelector('.md-search');
    const query = search.querySelector('.md-search__input');
    const output = search.querySelector('.md-search__output');

    // Material opens on query focus, including via its global shortcuts.
    query.tabIndex = -1;
    output.inert = !toggle.checked;
    search.setAttribute('aria-label', trigger.getAttribute('aria-label'));
    trigger.addEventListener('click', () => query.focus());
    toggle.addEventListener('change', () => {
        output.inert = !toggle.checked;
        if (!toggle.checked) trigger.focus();
    });

    // Material handles Tab on window. Don't let its default action move focus again.
    search.addEventListener('keydown', event => {
        if (event.key === 'Tab' && !event.ctrlKey && !event.metaKey) event.preventDefault();
    });

    // Material appends complete result items, including further batches on scroll.
    const results = search.querySelector('.md-search-result__list');
    new MutationObserver(records => {
        for (const record of records) {
            for (const item of record.addedNodes) {
                for (const link of item.querySelectorAll('.md-search-result__link')) {
                    const title = link.querySelector('h1, h2');
                    if (title) link.setAttribute('aria-label', title.textContent.trim());
                }
            }
        }
    }).observe(results, { childList: true });
})();
