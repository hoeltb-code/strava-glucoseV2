(() => {
  {
    const shades = ['#eef5ff', '#d8e8ff', '#bcd6ff', '#93bcfa'];
    for (const row of document.querySelectorAll('.vam-table tbody tr')) {
      const cells = [...row.querySelectorAll('[data-vam]')];
      const values = cells.map(cell => Number(cell.dataset.vam));
      const min = Math.min(...values), max = Math.max(...values);
      cells.forEach((cell, i) => {
        const level = max > min ? Math.round(3 * (values[i] - min) / (max - min)) : 0;
        cell.parentElement.style.backgroundColor = shades[level];
      });
    }
  }
  const sectionNames = new Set(['overview', 'climbs', 'vam', 'cardio', 'glycemia', 'splits', 'segments']);
  const tab = new URLSearchParams(window.location.search).get('tab');
  function reveal(id) {
    const target = document.getElementById(id);
    if (!target) return;
    const chapter = target.closest('.activity-chapter');
    if (chapter) chapter.open = true;
    target.scrollIntoView();
  }
  const followHash = () => reveal(window.location.hash.slice(1));
  if (window.location.hash) window.addEventListener('DOMContentLoaded', followHash);
  else if (sectionNames.has(tab)) window.addEventListener('DOMContentLoaded', () => reveal(`activity-${tab}`));
  window.addEventListener('hashchange', followHash);
  for (const link of document.querySelectorAll('.activity-story a[href^="#"]')) {
    link.addEventListener('click', () => {
      if (link.hash === window.location.hash) followHash();
    });
  }

  if (typeof Chart === 'undefined') return;
  const profileIds = new Set(['overviewAltitudeChart', 'heartRateElevationProfile', 'glucoseElevationProfile', 'vamElevationProfile']);
  const charts = new Set();
  Chart.register({
    id: 'activityProfileCursor',
    afterInit(chart) {
      if (profileIds.has(chart.canvas.id)) charts.add(chart);
    },
    afterDestroy(chart) {
      charts.delete(chart);
    },
    afterEvent(chart, args) {
      if (!charts.has(chart)) return;
      const active = args.event.type === 'mouseout' ? [] : chart.getActiveElements();
      const index = active.length ? active[0].index : null;
      for (const other of charts) {
        if (other === chart || other.$activityCursorIndex === index) continue;
        other.$activityCursorIndex = index;
        const element = index === null ? null : other.getDatasetMeta(0).data[index];
        const selected = element && !element.skip ? [{datasetIndex: 0, index}] : [];
        other.setActiveElements(selected);
        if (other.tooltip) other.tooltip.setActiveElements(selected, element ? {x: element.x, y: element.y} : {x: 0, y: 0});
        other.update('none');
      }
      chart.$activityCursorIndex = index;
      args.changed = true;
    },
    afterDatasetsDraw(chart) {
      if (!charts.has(chart) || chart.$activityCursorIndex == null) return;
      const point = chart.getDatasetMeta(0).data[chart.$activityCursorIndex];
      if (!point || point.skip) return;
      const {ctx, chartArea} = chart;
      ctx.save();
      ctx.strokeStyle = 'rgba(64,84,219,.6)';
      ctx.setLineDash([4, 4]);
      ctx.beginPath();
      ctx.moveTo(point.x, chartArea.top);
      ctx.lineTo(point.x, chartArea.bottom);
      ctx.stroke();
      ctx.restore();
    }
  });
  for (const chart of Object.values(Chart.instances)) {
    if (profileIds.has(chart.canvas.id)) charts.add(chart);
  }
})();
