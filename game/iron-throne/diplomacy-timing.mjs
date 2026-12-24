// Private letters (mode omitted) and Council replies share a generation window.
// Leave the browser another 15 seconds for Worker validation and transit.
export function diplomacyTiming(mode) {
  return mode === 'general'
    ? { providerMs: 12000, clientMs: 18000 }
    : { providerMs: 60000, clientMs: 75000 };
}
