import { describe, expect, it } from 'vitest'
import { formatMessage, translations } from './i18n'

describe('i18n translations', () => {
  it('has identical translation keys for English and French', () => {
    const enKeys = Object.keys(translations.en).sort()
    const frKeys = Object.keys(translations.fr).sort()
    expect(frKeys).toEqual(enKeys)
  })

  it('formats template placeholders cleanly', () => {
    expect(formatMessage('Live · updated {time}', { time: '8s ago' })).toBe(
      'Live · updated 8s ago'
    )
    expect(formatMessage('En direct · mis à jour {time}', { time: 'il y a 8s' })).toBe(
      'En direct · mis à jour il y a 8s'
    )
  })
})
