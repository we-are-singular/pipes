function initDirectiveTabs(): void {
  const groups = document.querySelectorAll<HTMLElement>("[data-tabs]")
  groups.forEach(group => {
    const tabs = [...group.querySelectorAll<HTMLButtonElement>('[role="tab"]')]
    const panels = [...group.querySelectorAll<HTMLElement>('[role="tabpanel"]')]
    if (tabs.length === 0 || panels.length === 0) return

    const activate = (nextTab: HTMLButtonElement, moveFocus = false): void => {
      const targetId = nextTab.getAttribute("aria-controls")
      for (const tab of tabs) {
        const selected = tab === nextTab
        tab.setAttribute("aria-selected", String(selected))
        tab.tabIndex = selected ? 0 : -1
      }
      for (const panel of panels) {
        panel.hidden = panel.id !== targetId
      }
      if (moveFocus) nextTab.focus()
    }

    tabs.forEach((tab, index) => {
      tab.addEventListener("click", () => activate(tab))
      tab.addEventListener("keydown", event => {
        if (event.key === "ArrowRight" || event.key === "ArrowDown") {
          event.preventDefault()
          const next = tabs[(index + 1) % tabs.length]
          if (next) activate(next, true)
        } else if (event.key === "ArrowLeft" || event.key === "ArrowUp") {
          event.preventDefault()
          const prev = tabs[(index - 1 + tabs.length) % tabs.length]
          if (prev) activate(prev, true)
        } else if (event.key === "Home") {
          event.preventDefault()
          const first = tabs[0]
          if (first) activate(first, true)
        } else if (event.key === "End") {
          event.preventDefault()
          const last = tabs[tabs.length - 1]
          if (last) activate(last, true)
        }
      })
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

initDirectiveTabs()
initCopyButtons()
