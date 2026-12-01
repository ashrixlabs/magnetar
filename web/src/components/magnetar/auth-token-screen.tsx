import { useState } from 'react'
import { Eye, EyeOff } from 'lucide-react'
import { canUseStaticFallback, isMockMode } from '@/api'
import { useI18n } from '@/context/i18n-provider'
import { useAuthStore } from '@/stores/auth-store'
import { LanguageSwitch } from '@/components/language-switch'
import { MagnetarVortexBanner } from '@/components/magnetar/logo'
import { ThemeSwitch } from '@/components/theme-switch'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'

export function AdminTokenScreen() {
  const setToken = useAuthStore((s) => s.setToken)
  const { t } = useI18n()
  const [value, setValue] = useState('')
  const [showToken, setShowToken] = useState(false)
  const [error, setError] = useState('')

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault()
    const trimmed = value.trim()
    if (!trimmed) {
      setError(t('tokenRequiredError'))
      return
    }
    setError('')
    setToken(trimmed)
  }

  return (
    <div className='relative flex min-h-svh items-center justify-center bg-muted/30 p-4'>
      <div className='absolute end-4 top-4 flex items-center gap-1'>
        <LanguageSwitch />
        <ThemeSwitch />
      </div>
      <Card className='w-full max-w-md'>
        <CardHeader className='space-y-3'>
          <MagnetarVortexBanner />
          <div className='space-y-1'>
            <CardTitle className='text-xl'>{t('enterTokenTitle')}</CardTitle>
            <CardDescription>{t('enterTokenDescription')}</CardDescription>
          </div>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleSubmit} className='space-y-4'>
            <div className='space-y-2'>
              <Label htmlFor='admin-token'>{t('adminTokenLabel')}</Label>
              <div className='relative'>
                <Input
                  id='admin-token'
                  type={showToken ? 'text' : 'password'}
                  value={value}
                  onChange={(e) => setValue(e.target.value)}
                  placeholder={t('adminTokenPlaceholder')}
                  autoFocus
                  autoComplete='off'
                  aria-invalid={error ? true : undefined}
                  className='pe-10 font-mono'
                />
                <Button
                  type='button'
                  variant='ghost'
                  size='icon'
                  onClick={() => setShowToken((prev) => !prev)}
                  aria-label={showToken ? t('hideToken') : t('showToken')}
                  className='absolute inset-y-0 inset-e-0 h-full px-3 text-muted-foreground hover:text-foreground'
                >
                  {showToken ? (
                    <EyeOff className='size-4' />
                  ) : (
                    <Eye className='size-4' />
                  )}
                </Button>
              </div>
              {error && (
                <p role='alert' className='text-xs text-destructive'>
                  {error}
                </p>
              )}
              {isMockMode ? (
                <p className='text-xs text-muted-foreground'>
                  {t('mockModeHintPrefix')} (
                  <code className='font-mono'>VITE_USE_MOCK=true</code>)
                  {t('mockModeHintMiddle')}
                  <code className='font-mono'>invalid</code>
                  {t('mockModeHintSuffix')}
                </p>
              ) : canUseStaticFallback ? (
                <p className='text-xs text-muted-foreground'>
                  {t('staticFallbackHint')}
                </p>
              ) : null}
            </div>
            <div className='flex flex-col gap-2'>
              <Button type='submit' className='w-full'>
                {t('continueButton')}
              </Button>
              {canUseStaticFallback && (
                <Button
                  type='button'
                  variant='outline'
                  className='w-full'
                  onClick={() => setToken('demo-static-token')}
                >
                  {t('continueStaticButton')}
                </Button>
              )}
            </div>
          </form>
        </CardContent>
      </Card>
    </div>
  )
}
