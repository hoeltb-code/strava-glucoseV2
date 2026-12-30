const near=(a,b,tolerance)=>Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(a-b)<=tolerance;
const angleNear=(a,b,tolerance)=>Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(((a-b)%360+540)%360-180)<=tolerance;
const pointNear=(a,b)=>a&&b&&near(a.lat,b.lat,1e-8)&&angleNear(a.lng,b.lng,1e-8)&&near(a.altitude,b.altitude,.001);

export function sameTrackingPose(before,after) {
  const a=before?.native,b=after?.native;
  return !!(a&&b&&before.frame_index===after.frame_index&&near(before.time_sec,after.time_sec,1e-8)
    &&pointNear(a.position,b.position)&&pointNear(a.target,b.target)
    &&angleNear(a.heading_deg,b.heading_deg,1e-5)&&near(a.tilt_deg,b.tilt_deg,1e-5)
    &&angleNear(a.roll_deg,b.roll_deg,1e-5)&&near(a.range_m,b.range_m,.001)
    &&near(a.vertical_fov_deg,b.vertical_fov_deg,1e-6));
}

// Bracket the screenshot with native pose reads. No second renderAt() call and
// no terrain-ready wait: both would advance or stall the controlled frame.
export async function captureTrackingFrame({before,capture,readCamera,maxAttempts=3}) {
  if(!before?.native||!Number.isInteger(maxAttempts)||maxAttempts<1||maxAttempts>3)throw Error('Caméra de capture manquante ou configuration invalide.');
  let current=before,cameraReadMs=0;
  for(let attempt=0;attempt<maxAttempts;attempt++){
    const screenshot=await capture(),started=performance.now(),after=await readCamera();
    cameraReadMs+=performance.now()-started;
    if(!after?.native||after.frame_index!==before.frame_index||!near(after.time_sec,before.time_sec,1e-8))throw Error('Le suivi caméra ne correspond pas à l’image capturée.');
    if(sameTrackingPose(current,after))return {screenshot,cameraTracking:after,retries:attempt,cameraReadMs:Math.round(cameraReadMs)};
    current=after;
  }
  throw Error('La caméra a changé pendant la capture. Image non enregistrée pour éviter un JSON désynchronisé.');
}
