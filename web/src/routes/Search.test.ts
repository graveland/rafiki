import { create } from '@bufbuild/protobuf'
import { flushSync, mount, unmount } from 'svelte'
import { expect, it, vi } from 'vitest'
import { RecallResponseSchema } from '../gen/rafiki/v1/control_pb'
import { control } from '../lib/client'
import Search from './Search.svelte'

vi.mock('../lib/client', () => ({
  control: { recall: vi.fn(), listChildren: vi.fn() },
}))

it('uses the leaf of a recall path only when the hit has no title', async () => {
  vi.mocked(control.recall).mockResolvedValue(create(RecallResponseSchema, {
    hits: [
      { id: 'nested', source: 'memory', path: 'projects.rafiki.routing' },
      { id: 'root', source: 'memory', path: 'standalone' },
      { id: 'titled', source: 'memory', path: 'projects.rafiki.testing', title: 'Testing guide' },
    ],
  }))
  const target = document.createElement('div')
  document.body.appendChild(target)
  const app = mount(Search, { target })

  try {
    flushSync()
    target.querySelector<HTMLButtonElement>('.tabs button:nth-child(2)')!.click()
    flushSync()
    const input = target.querySelector<HTMLInputElement>('input[placeholder="Search recall"]')!
    input.value = 'guide'
    input.dispatchEvent(new Event('input', { bubbles: true }))
    input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }))

    await vi.waitFor(() => {
      expect(Array.from(target.querySelectorAll('tbody td:nth-child(2)'), (cell) => cell.textContent))
        .toEqual(['routing', 'standalone', 'Testing guide'])
    })
  } finally {
    await unmount(app)
    target.remove()
  }
})
