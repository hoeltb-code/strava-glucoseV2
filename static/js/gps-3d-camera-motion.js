import {clamp,evaluateCameraKeyframes,cameraPlanAt,positionAtDistance} from './gps-3d-core.js?v=24';

function wave(timeSec,periodSec,phase=0){
  return Math.cos(phase+2*Math.PI*timeSec/periodSec);
}

function between(current,min,max,timeSec,periodSec){
  if(min===max)return min;
  const start=clamp(current,min,max);
  const phase=Math.acos(clamp(2*(start-min)/(max-min)-1,-1,1));
  return min+(max-min)*(1+wave(timeSec,periodSec,phase))/2;
}

export function applyCameraMotion(base,settings,timeSec){
  const result={...base},motion=settings.motion||{},time=Math.max(0,Number(timeSec)||0);
  const headingOffset=clamp(Number(settings.headingOffsetDeg)||0,-180,180);
  if(motion.heading?.enabled&&motion.heading.periodSec>0){
    result.heading=((result.heading+headingOffset*(wave(time,motion.heading.periodSec)-1))%360+360)%360;
  }
  for(const [key,field,limits] of [['altitude','range',[200,3000000]],['tilt','tilt',[20,180]]]){
    const option=motion[key];
    if(!option?.enabled)continue;
    const min=Number(option.min),max=Number(option.max),period=Number(option.periodSec);
    if(!Number.isFinite(min)||!Number.isFinite(max)||min<limits[0]||max>limits[1]||min>max||!Number.isFinite(period)||period<=0)continue;
    result[field]=between(result[field],min,max,time,period);
  }
  return result;
}

// Camera points take complete precedence, including the global left/right
// offset. Keep the saved automatic settings untouched for later reuse.
export function composeCameraPose(base, settings = {}, timeSec = 0, frames = []) {
  const validFrames = Array.isArray(frames) ? frames.filter(frame => frame && Number.isFinite(Number(frame.timeSec))) : [];
  if (validFrames.length) return evaluateCameraKeyframes(base, validFrames, timeSec);
  if (settings.motion?.enabled !== true) return {...base};
  const moved = applyCameraMotion(base, settings, timeSec);
  const offset = clamp(Number(settings.headingOffsetDeg) || 0, -180, 180);
  return {...moved, heading: ((moved.heading + offset) % 360 + 360) % 360};
}

// Predict one camera smoothing time ahead in video time. This compensates for
// the lag of the exponential camera filter without snapping to noisy GPS.
export const CAMERA_FOLLOW_LEAD_SEC = 1.15;

export function triathlonCameraSegment(segments, timing, timeSec) {
  const stages = timing?.stages || [];
  if (!stages.length) return null;
  const transition = (timing.transitions || []).find(item => timeSec >= item.startAtSec && timeSec < item.endAtSec);
  const stage = transition ? stages.find(item => item.segmentIndex === transition.previousIndex)
    : stages.find(item => timeSec >= item.startAtSec && timeSec < item.endAtSec)
      || (timeSec < stages[0].startAtSec ? stages[0] : stages.at(-1));
  return segments.find(item => item.index === stage?.segmentIndex) || null;
}

export function planFollowingCamera(route, distanceM, futureDistanceM, timeSec, options, segment = null, compensate = true) {
  const localRoute = segment?.coordinates?.length > 1 ? segment.coordinates : route;
  const offset = segment?.coordinates?.length > 1 ? segment.startDistanceM : 0;
  const length = localRoute.at(-1)?.distanceM || 0;
  const current = clamp(distanceM - offset, 0, length);
  const future = clamp(Math.max(distanceM, Number.isFinite(futureDistanceM) ? futureDistanceM : distanceM) - offset, 0, length);
  const camera = cameraPlanAt(localRoute, current, timeSec, options);
  // The prediction follows only the active segment and stops at its end.
  // Heading, tilt and the time-domain camera filter remain smoothed.
  if (compensate) camera.target = positionAtDistance(localRoute, future) || camera.target;
  return camera;
}
