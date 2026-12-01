import { createContext, useContext, useEffect, useState } from 'react'
import {
  formatMessage,
  type Language,
  type TranslationKey,
  translations,
} from '@/lib/i18n'

const LANG_STORAGE_KEY = 'magnetar_lang'

function readStoredLanguage(): Language {
  if (typeof window === 'undefined') return 'en'
  try {
    const stored = window.localStorage.getItem(LANG_STORAGE_KEY)
    if (stored === 'en' || stored === 'fr') return stored
  } catch {
    // Ignore storage errors
  }
  return 'en'
}

type I18nContextValue = {
  language: Language
  setLanguage: (lang: Language) => void
  t: (key: TranslationKey, vars?: Record<string, string | number>) => string
}

const I18nContext = createContext<I18nContextValue | null>(null)

export function I18nProvider({ children }: { children: React.ReactNode }) {
  const [language, _setLanguage] = useState<Language>(readStoredLanguage)

  useEffect(() => {
    document.documentElement.lang = language
  }, [language])

  const setLanguage = (lang: Language) => {
    try {
      window.localStorage.setItem(LANG_STORAGE_KEY, lang)
    } catch {
      // Ignore storage errors
    }
    _setLanguage(lang)
  }

  const t = (key: TranslationKey, vars?: Record<string, string | number>) => {
    const template = translations[language][key] ?? translations.en[key]
    return formatMessage(template, vars)
  }

  return (
    <I18nContext value={{ language, setLanguage, t }}>{children}</I18nContext>
  )
}

// eslint-disable-next-line react-refresh/only-export-components
export function useI18n() {
  const ctx = useContext(I18nContext)
  if (!ctx) {
    throw new Error('useI18n must be used within an I18nProvider')
  }
  return ctx
}
