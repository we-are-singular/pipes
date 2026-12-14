function initHeroSpotlight(): void {
  const roots = document.querySelectorAll<HTMLElement>("[data-spotlight]")
  roots.forEach(root => {
    const parts = root.querySelectorAll<HTMLElement>("[data-part]")
    const setFocus = (part: string): void => {
      root.dataset.focus = part
    }

    parts.forEach(el => {
      const part = el.dataset.part
      if (!part) return
      el.addEventListener("mouseenter", () => setFocus(part))
      el.addEventListener("focus", () => setFocus(part))
    })

    root.addEventListener("mouseleave", () => setFocus("all"))
    root.addEventListener("focusout", event => {
      const next = event.relatedTarget as Node | null
      if (!next || !root.contains(next)) setFocus("all")
    })
  })
}

function initCopyButtons(): void {
  const buttons = document.querySelectorAll<HTMLButtonElement>("[data-copy]")
  buttons.forEach(button => {
    let resetTimer = 0
    const idleLabel = button.dataset.copyLabel ?? button.textContent?.trim() ?? "Copy"

    button.addEventListener("click", async () => {
      const text = button.dataset.copy
      if (!text) return

      try {
        await navigator.clipboard.writeText(text)
        button.textContent = "Copied"
        button.dataset.copied = "true"
        window.clearTimeout(resetTimer)
        resetTimer = window.setTimeout(() => {
          button.textContent = idleLabel
          delete button.dataset.copied
        }, 1800)
      } catch {
        // Ignore clipboard errors in restricted or non-secure browser contexts
      }
    })
  })
}

initHeroSpotlight()
initCopyButtons()
