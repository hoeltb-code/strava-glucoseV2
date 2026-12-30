import test from 'node:test';
import assert from 'node:assert/strict';
import {trackVolume,decibelsToGain,musicGainLabel,musicTrackSettings,musicPlaybackPosition,syncMusicPlayback} from '../static/js/gps-3d-audio-tracks.js';

test('music defaults and saved settings retain independent volumes, zero and source metadata',()=>{
  const defaults=musicTrackSettings();
  assert.ok(Math.abs(defaults.volumePercent-100*Math.pow(10,-16/20))<1e-12);assert.equal(defaults.gainDb,-16);assert.equal(defaults.muted,false);assert.equal(defaults.loop,true);
  const saved={filename:'fond.mp3',volumePercent:0,startAtSec:12.5,loop:false,durationSec:40};
  const restored=musicTrackSettings(JSON.parse(JSON.stringify(saved)));
  assert.equal(restored.muted,true);assert.equal(restored.volumePercent,0);assert.equal(restored.loop,true);
  assert.equal(restored.startAtSec,12.5);assert.equal(restored.durationSec,40);
  assert.equal(trackVolume(undefined),100);
  assert.equal(trackVolume(0),0);
  assert.equal(trackVolume(200),100);
  assert.equal(trackVolume(-1),0);
  assert.equal(musicTrackSettings({volumePercent:null,startAtSec:NaN}).gainDb,-16);
});

test('decibels map to the same linear gain in preview, with saved attenuation and a separate mute',()=>{
  assert.equal(decibelsToGain(0),1);
  assert.equal(decibelsToGain(-20),.1);
  assert.ok(Math.abs(decibelsToGain(-6)-.5011872336)<1e-9);
  assert.equal(decibelsToGain(-60),.001);
  assert.equal(decibelsToGain(20),1);
  const legacy=musicTrackSettings({filename:'fond.mp3',volumePercent:20});
  assert.ok(Math.abs(decibelsToGain(legacy.gainDb)-.2)<1e-12);
  const saved=musicTrackSettings(JSON.parse(JSON.stringify({filename:'fond.mp3',gainDb:-24,muted:true})));
  assert.equal(saved.gainDb,-24);assert.equal(saved.muted,true);assert.equal(musicGainLabel(saved),'Muet');
  assert.equal(musicGainLabel({...saved,muted:false}),'-24 dB');
});

test('music seeks by video time and repeats to fill the film even with an older saved loop setting',()=>{
  const settings=musicTrackSettings({filename:'fond.mp3',startAtSec:10});
  assert.equal(musicPlaybackPosition(settings,9,4),null);
  assert.equal(musicPlaybackPosition(settings,10,4),0);
  assert.equal(musicPlaybackPosition(settings,13,4),3);
  assert.equal(musicPlaybackPosition(settings,15,4),1);
  assert.equal(musicPlaybackPosition({...settings,loop:false},15,4),1);
  assert.equal(musicPlaybackPosition({...settings,filename:''},15,4),null);
});

test('preview applies music volume and speed independently, pauses on stop/capture and resumes after seeks',()=>{
  const calls={play:0,pause:0};
  const element={src:'blob:provided',duration:4,currentTime:0,paused:true,seeking:false,
    play(){calls.play++;this.paused=false;return Promise.resolve();},pause(){calls.pause++;this.paused=true;}};
  const settings=musicTrackSettings({filename:'fond.mp3',startAtSec:10,volumePercent:25});
  syncMusicPlayback(element,settings,9,{playing:true});assert.equal(calls.play,0);
  syncMusicPlayback(element,settings,15,{playing:true,playbackRate:1.5});
  assert.equal(element.currentTime,1);assert.equal(element.volume,.25);assert.equal(element.playbackRate,1.5);
  assert.equal(calls.play,1);
  syncMusicPlayback(element,settings,16,{playing:false});assert.equal(element.paused,true);assert.equal(element.currentTime,2);
  syncMusicPlayback(element,settings,12,{playing:true});assert.equal(element.currentTime,2);assert.equal(calls.play,2);
  syncMusicPlayback(element,settings,13,{playing:true,enabled:false});assert.equal(element.paused,true);
  syncMusicPlayback(element,settings,13,{playing:true,filmDurationSec:13});assert.equal(element.paused,true);
  syncMusicPlayback(element,{...settings,gainDb:-20,muted:false},12,{playing:true,filmDurationSec:14});assert.equal(element.volume,.1);
  syncMusicPlayback(element,{...settings,muted:true},12,{playing:true,filmDurationSec:14});assert.equal(element.volume,0);
});
