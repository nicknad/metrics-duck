(() => {
  'use strict';

  const FONT = "'Segoe UI', system-ui, -apple-system, 'Helvetica Neue', Arial, sans-serif";
  const charts = new Map();
  const themeMedia = window.matchMedia('(prefers-color-scheme: dark)');

  const PALETTES = {
    dark: {
      ok: '#34d399',
      '4xx': '#fbbf24',
      '5xx': '#f87171',
      http: '#60a5fa',
      payment: '#c084fc',
      active: '#38bdf8',
      axisText: '#8b98ad',
      axisLine: 'rgba(148, 163, 184, 0.25)',
      splitLine: 'rgba(148, 163, 184, 0.12)',
      legendText: '#a9b6cc',
      tooltipBg: 'rgba(15, 23, 42, 0.96)',
      tooltipBorder: 'rgba(148, 163, 184, 0.28)',
      tooltipText: '#e2e8f0',
      shadow: 'rgba(148, 163, 184, 0.08)',
    },
    light: {
      ok: '#047857',
      '4xx': '#b45309',
      '5xx': '#b91c1c',
      http: '#1d4ed8',
      payment: '#7e22ce',
      active: '#0369a1',
      axisText: '#52607a',
      axisLine: 'rgba(15, 23, 42, 0.22)',
      splitLine: 'rgba(15, 23, 42, 0.1)',
      legendText: '#475569',
      tooltipBg: 'rgba(255, 255, 255, 0.98)',
      tooltipBorder: 'rgba(15, 23, 42, 0.16)',
      tooltipText: '#0f172a',
      shadow: 'rgba(15, 23, 42, 0.07)',
    },
  };

  function currentPalette() {
    return themeMedia.matches ? PALETTES.dark : PALETTES.light;
  }

  function axisText(palette) {
    return { color: palette.axisText, fontSize: 11, fontFamily: FONT };
  }

  function legend(palette) {
    return {
      top: 0,
      right: 0,
      itemWidth: 10,
      itemHeight: 10,
      itemGap: 14,
      icon: 'roundRect',
      textStyle: { color: palette.legendText, fontSize: 11, fontFamily: FONT },
    };
  }

  function tooltipBase(palette) {
    return {
      backgroundColor: palette.tooltipBg,
      borderColor: palette.tooltipBorder,
      borderWidth: 1,
      padding: [8, 10],
      textStyle: { color: palette.tooltipText, fontSize: 12, fontFamily: FONT },
      confine: true,
    };
  }

  function pad2(value) {
    return value < 10 ? '0' + value : String(value);
  }

  function utcClock(epochMs, withSeconds) {
    const date = new Date(epochMs);
    const base = pad2(date.getUTCHours()) + ':' + pad2(date.getUTCMinutes());
    return withSeconds ? base + ':' + pad2(date.getUTCSeconds()) + ' UTC' : base + ' UTC';
  }

  function utcAxisLabel(epochMs, spanMs) {
    const date = new Date(epochMs);
    if (spanMs > 12 * 60 * 60 * 1000) {
      return pad2(date.getUTCMonth() + 1) + '-' + pad2(date.getUTCDate()) + ' ' +
        pad2(date.getUTCHours()) + ':' + pad2(date.getUTCMinutes());
    }
    return pad2(date.getUTCHours()) + ':' + pad2(date.getUTCMinutes());
  }

  function formatMs(value) {
    if (!Number.isFinite(value)) {
      return '—';
    }
    if (value >= 1000) {
      return (value / 1000).toFixed(2) + ' s';
    }
    return (value >= 10 ? value.toFixed(1) : value.toFixed(2)) + ' ms';
  }

  function escapeHtml(value) {
    return String(value)
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;')
      .replaceAll("'", '&#39;');
  }

  function pointValue(point) {
    return Array.isArray(point.value) ? point.value[1] : point.value;
  }

  function pointTime(point) {
    return Array.isArray(point.value) ? point.value[0] : point.axisValue;
  }

  function buildRequestsOption(snapshot) {
    const palette = currentPalette();
    const classes = [
      { key: 'ok', name: 'OK', color: palette.ok },
      { key: '4xx', name: '4xx', color: palette['4xx'] },
      { key: '5xx', name: '5xx', color: palette['5xx'] },
    ];
    const maps = new Map(classes.map((item) => [item.key, new Map()]));
    const bucketSet = new Set();

    for (const row of snapshot.requestSeries || []) {
      const map = maps.get(row.statusClass);
      if (!map) {
        continue;
      }
      map.set(row.bucketMs, (map.get(row.bucketMs) || 0) + row.requests);
      bucketSet.add(row.bucketMs);
    }

    const buckets = Array.from(bucketSet).sort((a, b) => a - b);
    const labels = buckets.map((ms) => (snapshot.windowMinutes <= 60 ? utcClock(ms, true) : utcClock(ms, false)).replace(' UTC', ''));
    const series = classes.map((item) => ({
      name: item.name,
      type: 'bar',
      stack: 'requests',
      barMaxWidth: 18,
      itemStyle: { color: item.color },
      emphasis: { focus: 'series' },
      data: buckets.map((ms) => maps.get(item.key).get(ms) || 0),
    }));

    return {
      animation: false,
      textStyle: { fontFamily: FONT },
      grid: { left: 6, right: 12, top: 32, bottom: 4, containLabel: true },
      legend: legend(palette),
      tooltip: {
        ...tooltipBase(palette),
        trigger: 'axis',
        axisPointer: { type: 'shadow', shadowStyle: { color: palette.shadow } },
        formatter: (params) => {
          if (!params || params.length === 0) {
            return '';
          }
          const bucketMs = buckets[params[0].dataIndex];
          if (bucketMs === undefined) {
            return '';
          }
          let total = 0;
          const rows = [];
          for (const point of params) {
            const value = Number(point.value) || 0;
            total += value;
            rows.push(
              '<div class="tt-row"><span class="tt-dot" style="background:' + point.color + '"></span>' +
              escapeHtml(point.seriesName) + ' <strong>' + value.toLocaleString('en-US') + '</strong></div>'
            );
          }
          return '<div class="tt-title">' + utcClock(bucketMs, true) + '</div>' + rows.join('') +
            '<div class="tt-total">Total <strong>' + total.toLocaleString('en-US') + '</strong></div>';
        },
      },
      xAxis: {
        type: 'category',
        data: labels,
        boundaryGap: true,
        axisLine: { lineStyle: { color: palette.axisLine } },
        axisTick: { show: false },
        axisLabel: { ...axisText(palette), hideOverlap: true },
      },
      yAxis: {
        type: 'value',
        minInterval: 1,
        splitLine: { lineStyle: { color: palette.splitLine } },
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: axisText(palette),
      },
      series,
    };
  }

  function buildLatencyOption(snapshot) {
    const palette = currentPalette();
    const spanMs = snapshot.windowEndedAtMs - snapshot.windowStartedAtMs;
    const toPoints = (rows) => (rows || [])
      .map((row) => [row.bucketMs, Math.round(Number(row.valueMs) * 100) / 100])
      .sort((a, b) => a[0] - b[0]);
    const series = [];
    const http = toPoints(snapshot.httpLatencySeries);
    const payment = toPoints(snapshot.paymentLatencySeries);

    if (http.length > 0) {
      series.push({
        name: 'HTTP p95',
        type: 'line',
        data: http,
        showSymbol: false,
        lineStyle: { width: 2, color: palette.http },
        itemStyle: { color: palette.http },
        emphasis: { focus: 'series' },
      });
    }
    if (payment.length > 0) {
      series.push({
        name: 'Payment p95',
        type: 'line',
        data: payment,
        showSymbol: false,
        lineStyle: { width: 2, color: palette.payment },
        itemStyle: { color: palette.payment },
        emphasis: { focus: 'series' },
      });
    }

    return {
      animation: false,
      textStyle: { fontFamily: FONT },
      grid: { left: 6, right: 14, top: 32, bottom: 4, containLabel: true },
      legend: legend(palette),
      tooltip: {
        ...tooltipBase(palette),
        trigger: 'axis',
        axisPointer: { type: 'line', lineStyle: { color: palette.axisLine } },
        formatter: (params) => {
          if (!params || params.length === 0) {
            return '';
          }
          const timestamp = pointTime(params[0]);
          const rows = [];
          for (const point of params) {
            rows.push(
              '<div class="tt-row"><span class="tt-dot" style="background:' + point.color + '"></span>' +
              escapeHtml(point.seriesName) + ' <strong>' + formatMs(Number(pointValue(point))) + '</strong></div>'
            );
          }
          return '<div class="tt-title">' + utcClock(timestamp, true) + '</div>' + rows.join('');
        },
      },
      xAxis: {
        type: 'time',
        min: snapshot.windowStartedAtMs,
        max: snapshot.windowEndedAtMs,
        axisLine: { lineStyle: { color: palette.axisLine } },
        axisTick: { show: false },
        splitLine: { show: false },
        axisLabel: { ...axisText(palette), hideOverlap: true, formatter: (value) => utcAxisLabel(value, spanMs) },
      },
      yAxis: {
        type: 'value',
        min: 0,
        splitLine: { lineStyle: { color: palette.splitLine } },
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { ...axisText(palette), formatter: (value) => formatMs(value) },
      },
      series,
    };
  }

  function buildActiveOption(snapshot) {
    const palette = currentPalette();
    const spanMs = snapshot.windowEndedAtMs - snapshot.windowStartedAtMs;
    const points = (snapshot.activePaymentsSeries || [])
      .map((row) => [row.bucketMs, Math.round(Number(row.avgValue) * 100) / 100])
      .sort((a, b) => a[0] - b[0]);
    const max = points.reduce((highest, point) => Math.max(highest, point[1] || 0), 0);

    return {
      animation: false,
      textStyle: { fontFamily: FONT },
      grid: { left: 6, right: 14, top: 14, bottom: 4, containLabel: true },
      tooltip: {
        ...tooltipBase(palette),
        trigger: 'axis',
        axisPointer: { type: 'line', lineStyle: { color: palette.axisLine } },
        formatter: (params) => {
          if (!params || params.length === 0) {
            return '';
          }
          const point = params[0];
          return '<div class="tt-title">' + utcClock(pointTime(point), true) + '</div>' +
            '<div class="tt-row"><span class="tt-dot" style="background:' + palette.active + '"></span>Active payments (avg) <strong>' +
            Number(pointValue(point)).toFixed(2) + '</strong></div>';
        },
      },
      xAxis: {
        type: 'time',
        min: snapshot.windowStartedAtMs,
        max: snapshot.windowEndedAtMs,
        axisLine: { lineStyle: { color: palette.axisLine } },
        axisTick: { show: false },
        splitLine: { show: false },
        axisLabel: { ...axisText(palette), hideOverlap: true, formatter: (value) => utcAxisLabel(value, spanMs) },
      },
      yAxis: {
        type: 'value',
        min: 0,
        max: Math.max(1, Math.ceil(max * 1.15)),
        minInterval: 1,
        splitLine: { lineStyle: { color: palette.splitLine } },
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: axisText(palette),
      },
      series: [{
        name: 'Active payments',
        type: 'line',
        data: points,
        showSymbol: false,
        lineStyle: { width: 2, color: palette.active },
        itemStyle: { color: palette.active },
        areaStyle: { color: palette.active, opacity: 0.16 },
      }],
    };
  }

  function disposeCharts() {
    for (const chart of charts.values()) {
      try {
        chart.dispose();
      } catch (error) {
        console.error('Failed to dispose chart', error);
      }
    }
    charts.clear();
  }

  function initChart(id, option) {
    const element = document.getElementById(id);
    if (!element || typeof echarts === 'undefined') {
      return;
    }
    const chart = echarts.init(element, null, { renderer: 'canvas' });
    chart.setOption(option);
    charts.set(id, chart);
  }

  function renderCharts() {
    disposeCharts();
    const dataElement = document.getElementById('chart-data');
    if (!dataElement) {
      return;
    }

    let snapshot;
    try {
      snapshot = JSON.parse(dataElement.textContent || '{}');
    } catch (error) {
      console.error('Failed to parse chart data', error);
      return;
    }

    if (!snapshot.hasData) {
      return;
    }

    if (document.getElementById('requests-chart')) {
      initChart('requests-chart', buildRequestsOption(snapshot));
    }
    if (document.getElementById('latency-chart')) {
      initChart('latency-chart', buildLatencyOption(snapshot));
    }
    if (document.getElementById('active-chart')) {
      initChart('active-chart', buildActiveOption(snapshot));
    }
  }

  document.addEventListener('htmx:before:swap', disposeCharts, true);
  document.addEventListener('htmx:after:swap', renderCharts, true);
  themeMedia.addEventListener('change', renderCharts);

  let resizeTimer;
  window.addEventListener('resize', () => {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(() => {
      for (const chart of charts.values()) {
        chart.resize();
      }
    }, 120);
  });
})();
