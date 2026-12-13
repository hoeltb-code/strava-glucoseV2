export function outingTimes(journey, durationMinutes) {
  const departure = Date.parse(journey.departure), start = Date.parse(journey.arrival);
  if (!Number.isFinite(departure) || !Number.isFinite(start) || start <= departure ||
      !Number.isFinite(durationMinutes) || durationMinutes < 0) {
    throw Error('Horaires du train ou durée de randonnée invalides.');
  }
  return {
    hikeStart: new Date(start).toISOString(),
    hikeEnd: new Date(start + durationMinutes * 60000).toISOString(),
  };
}
