/** A bounded DOM description of one active continuous color encoding. */
export interface Colorbar {
  readonly layer: number;
  readonly label: string;
  readonly domain: readonly number[];
  readonly stops: readonly string[];
  readonly labels?: readonly string[];
}

/** Mount colorbar chrome only for figures requesting continuous color channels. */
export default function Colorbars({
  bars,
  className,
}: {
  bars: readonly Colorbar[];
  className?: string;
}): JSX.Element | null {
  if (bars.length === 0) return null;
  return (
    <div className={`sonar-colorbars ${className ?? ''}`}>
      {bars.map(bar => (
        <div
          key={bar.layer}
          data-testid={`sonar-colorbar-${bar.layer}`}
          className="sonar-colorbar"
        >
          <span>{bar.label}</span>
          <span>
            {bar.labels?.[1] ??
              bar.domain[1].toLocaleString(undefined, {
                maximumSignificantDigits: 5,
              })}
          </span>
          <div
            className="sonar-colorbar-ramp"
            style={{
              background: `linear-gradient(to top, ${bar.stops.join(',')})`,
            }}
          />
          <span>
            {bar.labels?.[0] ??
              bar.domain[0].toLocaleString(undefined, {
                maximumSignificantDigits: 5,
              })}
          </span>
        </div>
      ))}
    </div>
  );
}
