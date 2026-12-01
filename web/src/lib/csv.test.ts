import { describe, expect, it } from 'vitest'
import { buildCsv } from './csv'

describe('buildCsv', () => {
  it('escapes commas, quotes, and newlines', () => {
    const csv = buildCsv(
      ['Path', 'Notes'],
      [
        ['docs/a.pdf', 'plain'],
        ['docs/"quoted",file.pdf', 'line1\nline2'],
      ]
    )

    expect(csv).toBe(
      'Path,Notes\r\ndocs/a.pdf,plain\r\n"docs/""quoted"",file.pdf","line1\nline2"'
    )
  })
})
