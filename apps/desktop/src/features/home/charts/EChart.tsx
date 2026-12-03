import { BarChart, GaugeChart, LineChart } from "echarts/charts";
import { GridComponent, LegendComponent, MarkLineComponent, TooltipComponent } from "echarts/components";
import { getInstanceByDom, init, use, type EChartsCoreOption } from "echarts/core";
import { SVGRenderer } from "echarts/renderers";
import { useKeepAliveContext } from "keepalive-for-react";
import { useEffect, useRef, type MouseEventHandler } from "react";
import styles from "./EChart.module.scss";

use([BarChart, GaugeChart, LineChart, GridComponent, LegendComponent, MarkLineComponent, TooltipComponent, SVGRenderer]);

type EChartProps = {
  option: EChartsCoreOption;
  className?: string;
  onMouseEnter?: MouseEventHandler<HTMLDivElement>;
  onMouseLeave?: MouseEventHandler<HTMLDivElement>;
};

export function EChart({ option, className = styles.root, onMouseEnter, onMouseLeave }: EChartProps) {
  const element = useRef<HTMLDivElement>(null);
  const { active } = useKeepAliveContext();

  useEffect(() => {
    if (!active) return;
    const node = element.current;
    if (!node) return;
    const chart = init(node, undefined, { renderer: "svg" });
    let resizeFrame = 0;
    let lastWidth = -1;
    let lastHeight = -1;
    const resize = () => {
      window.cancelAnimationFrame(resizeFrame);
      resizeFrame = window.requestAnimationFrame(() => {
        const bounds = node.getBoundingClientRect();
        const width = Math.floor(bounds.width);
        const height = Math.floor(bounds.height);
        if (width <= 0 || height <= 0 || (width === lastWidth && height === lastHeight)) return;
        lastWidth = width;
        lastHeight = height;
        chart.resize({ width, height });
      });
    };
    const observer = new ResizeObserver(resize);
    observer.observe(node);
    resize();
    return () => {
      window.cancelAnimationFrame(resizeFrame);
      observer.disconnect();
      chart.dispose();
      node.replaceChildren();
    };
  }, [active]);

  useEffect(() => {
    if (!active) return;
    const node = element.current;
    if (node) getInstanceByDom(node)?.setOption(option, { notMerge: true });
  }, [active, option]);

  return <div ref={element} className={className} onMouseEnter={onMouseEnter} onMouseLeave={onMouseLeave} />;
}
