import { cn } from '@/lib/utils'

const BASE_URL = import.meta.env.BASE_URL

export function MagnetarOrbitLogo({
  className,
  alt = 'Magnetar',
}: {
  className?: string
  alt?: string
}) {
  return (
    <div
      className={cn(
        'flex shrink-0 items-center justify-center overflow-hidden rounded-lg bg-slate-950 ring-1 ring-slate-800/80',
        className
      )}
    >
      <img
        src={`${BASE_URL}images/magnetar-orbit.png`}
        alt={alt}
        className='size-full object-contain p-0.5'
      />
    </div>
  )
}

export function MagnetarVortexBanner({
  className,
  alt = 'Magnetar — Pull · Prepare · Power — The Centralized Data Ingestion Platform',
}: {
  className?: string
  alt?: string
}) {
  return (
    <div
      className={cn(
        'flex w-full items-center justify-center overflow-hidden rounded-lg bg-slate-950 px-4 py-3 ring-1 ring-slate-800/80',
        className
      )}
    >
      <img
        src={`${BASE_URL}images/magnetar-vortex.png`}
        alt={alt}
        className='h-auto max-h-40 w-full object-contain'
      />
    </div>
  )
}
