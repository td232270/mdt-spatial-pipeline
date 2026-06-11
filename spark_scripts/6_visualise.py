import psycopg2
import pandas as pd
from keplergl import KeplerGl
import argparse
import sys
import json
import base64

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Ngày chạy pipeline (YYYY-MM-DD)")
    args = parser.parse_args()

    print(f"🚀 Đang kéo toàn bộ dữ liệu ngày {args.date} để kết xuất Kepler.gl Dashboard...")
    
    # 1. Kết nối PostGIS
    try:
        conn = psycopg2.connect(
            host="postgis-dw", 
            port=5432,
            database="mdt_db",
            user="postgres",
            password="postgres"
        )
    except Exception as e:
        print(f"❌ Lỗi kết nối PostGIS: {e}")
        sys.exit(1)

    # 2. Query dữ liệu Không gian (Bổ sung Bandwidth và Distance)
    query_spatial = """
        SELECT 
            h3_index,
            cell_id,               
            cell_lat,              
            cell_lon,              
            h3_center_lat,         
            h3_center_lon,         
            user_density_count AS user_density, 
            avg_rsrp,
            avg_distance_km,
            bandwidth,
            CAST(date || ' ' || hour || ':00:00' AS TIMESTAMP) AS record_time
        FROM mdt_spatial_gold
        WHERE date = %s
        ORDER BY hour ASC
    """
    
    # 3. Query dữ liệu Báo cáo chất lượng (Audit Report)
    query_audit = """
        SELECT *
        FROM mdt_audit_report
        WHERE date = %s
        ORDER BY hour ASC
    """
    
    query_heatmap = """
        SELECT 
            hour,
            EXTRACT(ISODOW FROM CAST(date AS DATE)) as dow_num,
            AVG(user_density_count) AS avg_density      
        FROM mdt_spatial_gold
        WHERE CAST(date AS DATE) BETWEEN CAST(%s AS DATE) - INTERVAL '28 days' AND CAST(%s AS DATE)
        GROUP BY hour, dow_num
        ORDER BY dow_num ASC, hour ASC
    """
    try:
        df_spatial = pd.read_sql_query(query_spatial, conn, params=(args.date,))
        
        # --- ÉP KIỂU CHỐNG LỖI CRASH KELPER ---
        float_cols = ['cell_lat', 'cell_lon', 'h3_center_lat', 'h3_center_lon', 'avg_rsrp']
        for col in float_cols:
            df_spatial[col] = pd.to_numeric(df_spatial[col], errors='coerce')
            
        # Lấp đầy các giá trị rỗng để chống lỗi format trên Tooltip và Filter
        df_spatial['avg_distance_km'] = pd.to_numeric(df_spatial['avg_distance_km'], errors='coerce').fillna(0.0)
        df_spatial['user_density'] = pd.to_numeric(df_spatial['user_density'], errors='coerce').fillna(0).astype(int)
        df_spatial['bandwidth'] = pd.to_numeric(df_spatial['bandwidth'], errors='coerce').fillna(20).astype(int)
        
        df_spatial['h3_index'] = df_spatial['h3_index'].astype(str)
        df_spatial['record_time'] = pd.to_datetime(df_spatial['record_time']).dt.strftime('%Y-%m-%d %H:%M:%S')
        # ---------------------------------------------------------
        
        try:
            df_audit = pd.read_sql_query(query_audit, conn, params=(args.date,))
        except:
            df_audit = pd.DataFrame() 
            
        try:
            df_hm = pd.read_sql_query(query_heatmap, conn, params=(args.date, args.date))
        except Exception as e:
            print(f"⚠️ Không kéo được data lịch sử cho Heatmap: {e}")
            df_hm = pd.DataFrame()
            
    except Exception as e:
        print(f"❌ Lỗi truy vấn dữ liệu SQL: {e}")
        conn.close()
        sys.exit(1)
        
    conn.close() 

    if df_spatial.empty:
        print(f"⚠️ Không có dữ liệu không gian cho ngày {args.date}. Dừng tạo bản đồ.")
        sys.exit(0)

    print(f"📊 Đã tải {len(df_spatial)} bản ghi. Đang dựng siêu bản đồ 3D Kepler...")

    # =========================================================================
    # CHUẨN BỊ VÀ TÍNH TOÁN DỮ LIỆU XU HƯỚNG / DỰ BÁO EMA
    # =========================================================================
    df_spatial['record_time_dt'] = pd.to_datetime(df_spatial['record_time'])
    hourly_trend = df_spatial.groupby('record_time_dt').agg(
        total_density=('user_density', 'sum'),
        mean_rsrp=('avg_rsrp', 'mean'),
        poor_quality_cells=('avg_rsrp', lambda x: (x < -110).sum())
    ).reset_index()

    last_time = hourly_trend['record_time_dt'].max()
    future_times = [last_time + pd.Timedelta(hours=i) for i in range(1, 4)]
    future_df = pd.DataFrame({'record_time_dt': future_times})
    
    future_df['total_density'] = hourly_trend['total_density'].ewm(span=4).mean().iloc[-1]
    future_df['mean_rsrp'] = hourly_trend['mean_rsrp'].ewm(span=4).mean().iloc[-1]
    future_df['poor_quality_cells'] = hourly_trend['poor_quality_cells'].ewm(span=4).mean().iloc[-1]
    
    hourly_trend['is_forecast'] = False
    future_df['is_forecast'] = True
    combined_trend = pd.concat([hourly_trend, future_df], ignore_index=True)
    combined_trend['hour_label'] = combined_trend['record_time_dt'].dt.strftime('%H:00')

    js_labels = json.dumps(combined_trend['hour_label'].tolist())
    js_density = json.dumps(combined_trend['total_density'].tolist())
    js_rsrp = json.dumps(combined_trend['mean_rsrp'].round(2).tolist())
    js_poor_cells = json.dumps(combined_trend['poor_quality_cells'].tolist())
    js_is_forecast = json.dumps(combined_trend['is_forecast'].tolist())

    # =========================================================================
    # CHUẨN BỊ DATA VÀ CẤU HÌNH CHO VIETTEL HEATMAP (DAY OF WEEK vs HOUR)
    # =========================================================================
    dow_map = {1: "Thứ 2", 2: "Thứ 3", 3: "Thứ 4", 4: "Thứ 5", 5: "Thứ 6", 6: "Thứ 7", 7: "Chủ Nhật"}
    heatmap_dict = {f"{h}_{d}": 0.0 for d in range(1, 8) for h in range(24)}

    max_density = 1
    if not df_hm.empty:
        max_density = float(df_hm['avg_density'].max()) if df_hm['avg_density'].max() > 0 else 1
        for _, row in df_hm.iterrows():
            h_int = int(row['hour'])
            d_int = int(row['dow_num'])
            if d_int in dow_map:
                heatmap_dict[f"{h_int}_{d_int}"] = float(row['avg_density'])

    heatmap_list = [{"x": f"{h:02d}:00", "y": dow_map[d], "v": heatmap_dict[f"{h}_{d}"]} for d in range(1, 8) for h in range(24)]

    js_heatmap_data = json.dumps(heatmap_list)
    js_hours_labels = json.dumps([f"{i:02d}:00" for i in range(24)])
    js_dow_labels = json.dumps(["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6", "Thứ 7", "Chủ Nhật"])

    # =========================================================================
    # --- BẮT ĐẦU CẤU HÌNH BẢN ĐỒ VÀ WIDGET ---
    # =========================================================================
    esri_style = {
        "version": 8,
        "sources": {
            "esri-satellite": {
                "type": "raster",
                "tiles": ["https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}"],
                "tileSize": 256
            },
            "esri-labels": {
                "type": "raster",
                "tiles": ["https://server.arcgisonline.com/ArcGIS/rest/services/Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}"],
                "tileSize": 256
            }
        },
        "layers": [
            {"id": "satellite-layer", "type": "raster", "source": "esri-satellite", "minzoom": 0, "maxzoom": 22},
            {"id": "labels-layer", "type": "raster", "source": "esri-labels", "minzoom": 0, "maxzoom": 22}
        ]
    }
    style_json_str = json.dumps(esri_style)
    b64_style = base64.b64encode(style_json_str.encode("utf-8")).decode("utf-8")
    style_data_uri = f"data:application/json;base64,{b64_style}"

    map_config = {
        "version": "v1",
        "config": {
            "visState": {
                "filters": [
                    {
                        "dataId": ["MDT_Coverage_Live"],
                        "id": "time-filter",
                        "name": ["record_time"],
                        "type": "timeRange",
                        "enlarged": True 
                    }
                    # Đã loại bỏ filter tĩnh của Bandwidth và Distance để tránh Crash Kepler UI
                ],
                "layers": [
                    {
                        "id": "h3-hexagon-layer",
                        "type": "hexagonId",
                        "config": {
                            "dataId": "MDT_Coverage_Live",
                            "label": "Bản đồ H3 (Độ cao: User, Màu: RSRP)",
                            "columns": {"hex_id": "h3_index"},
                            "colorField": {"name": "avg_rsrp", "type": "real"},
                            "colorScale": "quantize",
                            "sizeField": {"name": "user_density", "type": "integer"},
                            "sizeScale": "linear",
                            "isVisible": True,
                            "visConfig": {
                                "opacity": 0.8,
                                "coverage": 0.95,
                                "enable3d": True,
                                "elevationScale": 20,
                                "sizeRange": [0, 500],
                                "colorRange": {
                                    "name": "ColorBrewer RdYlGn-6",
                                    "type": "diverging",
                                    "category": "ColorBrewer",
                                    "colors": ["#d73027", "#fc8d59", "#fee08b", "#d9ef8b", "#91cf60", "#1a9850"]
                                }
                            }
                        }
                    },
                    {
                        "id": "arc-signal-layer",
                        "type": "arc",
                        "config": {
                            "dataId": "MDT_Coverage_Live",
                            "label": "Tia sóng Trạm - H3",
                            "color": [248, 149, 112],
                            "columns": {
                                "lat0": "cell_lat", "lng0": "cell_lon",
                                "lat1": "h3_center_lat", "lng1": "h3_center_lon"
                            },
                            "isVisible": True,
                            "visConfig": {
                                "opacity": 0.8, "thickness": 2,
                                "colorRange": {
                                    "name": "Global Warming", "type": "sequential", "category": "Uber",
                                    "colors": ["#5A1846", "#900C3F", "#C70039", "#E3611C", "#F1920E", "#FFC300"]
                                },
                                "targetColor": [255, 203, 153]
                            }
                        }
                    }
                ],
                "interactionConfig": {
                    "tooltip": {
                        "fieldsToShow": {
                            "MDT_Coverage_Live": [
                                {"name": "cell_id", "format": None},
                                {"name": "user_density", "format": None},
                                {"name": "avg_rsrp", "format": None},
                                {"name": "bandwidth", "format": None},
                                {"name": "avg_distance_km", "format": None} # Set thành None để an toàn tuyệt đối
                            ]
                        },
                        "enabled": True
                    }
                }
            },
            "mapState": {"latitude": 20.9740, "longitude": 105.7745, "zoom": 10, "pitch": 45, "bearing": 0},
            "mapStyle": {
                "styleType": "esri_satellite",
                "mapStyles": {
                    "esri_satellite": {
                        "id": "esri_satellite", "label": "ESRI Satellite", "url": style_data_uri, "custom": True
                    }
                }
            }
        }
    }

    # 4. Khởi tạo Kepler.gl
    m = KeplerGl(height=800, config=map_config)

    # 5. Bơm Data vào bản đồ
    m.add_data(data=df_spatial, name="MDT_Coverage_Live")
    if not df_audit.empty:
        m.add_data(data=df_audit, name="Quality_Audit_Report")

    # 6. Xuất ra file HTML
    output_file = f"/opt/airflow/dags/kepler_dashboard_{args.date}.html"
    try:
        m.save_to_html(file_name=output_file, read_only=False)
        print(f"✅ Đã lưu file HTML gốc tại {output_file}")
        
        with open(output_file, "r", encoding="utf-8") as f:
            html_content = f.read()
        
        dashboard_injection = f"""
        <style>
            html, body {{
                width: 100% !important; 
                height: 100vh !important; 
                margin: 0 !important; 
                padding: 0 !important; 
                overflow: hidden !important;
            }}
            #insight-panel {{
                position: absolute; top: 15px; right: 15px; width: 420px; 
                background: rgba(18, 20, 22, 0.9); backdrop-filter: blur(8px);
                border: 1px solid rgba(255,255,255,0.1); border-radius: 12px;
                color: #e2e8f0; z-index: 9999; box-shadow: 0 10px 25px rgba(0,0,0,0.5);
                font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            }}
            .panel-header {{
                display: flex; justify-content: space-between; align-items: center;
                padding: 15px 20px;
                border-bottom: 1px solid rgba(255,255,255,0.1);
            }}
            .insight-title {{ font-size: 16px; margin: 0; font-weight: bold; color: #fff; }}
            #toggle-panel-btn {{
                background: none; border: none; color: #a0aec0; font-size: 18px; cursor: pointer; outline: none;
                transition: color 0.2s; padding: 0;
            }}
            #toggle-panel-btn:hover {{ color: #fff; }}
            #panel-content {{
                padding: 0 20px 20px 20px;
                max-height: 80vh; overflow-y: auto;
                transition: all 0.3s ease;
            }}
            .chart-container {{ margin-top: 20px; }}
        </style>
        
        <div id="insight-panel">
            <div class="panel-header">
                <h3 class="insight-title">Network Insights & Forecast</h3>
                <button id="toggle-panel-btn" title="Thu gọn/Mở rộng">➖</button>
            </div>
            <div id="panel-content">
                <div class="chart-container"><canvas id="chartHeatmap" height="150"></canvas></div>
                <div class="chart-container"><canvas id="chartPoor"></canvas></div>
                <div class="chart-container"><canvas id="chartDensity"></canvas></div>
                <div class="chart-container"><canvas id="chartRsrp"></canvas></div>
            </div>
        </div>

        <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
        <script src="https://cdn.jsdelivr.net/npm/chartjs-chart-matrix@2.0.1/dist/chartjs-chart-matrix.min.js"></script>
        <script>
            // Xử lý bật tắt Panel
            const toggleBtn = document.getElementById('toggle-panel-btn');
            const panelContent = document.getElementById('panel-content');
            let isPanelOpen = true;

            toggleBtn.addEventListener('click', () => {{
                isPanelOpen = !isPanelOpen;
                if (isPanelOpen) {{
                    panelContent.style.display = 'block';
                    toggleBtn.innerText = '➖';
                }} else {{
                    panelContent.style.display = 'none';
                    toggleBtn.innerText = '➕';
                }}
            }});

            const labels = {js_labels};
            const isForecast = {js_is_forecast};
            
            const pointStyles = isForecast.map(f => f ? 'triangle' : 'circle');
            const segmentStyles = ctx => ctx.p1DataIndex >= labels.length - 3 ? [5, 5] : undefined;

            const commonOptions = {{
                responsive: true,
                plugins: {{ legend: {{ display: false }} }},
                scales: {{ 
                    x: {{ ticks: {{ color: '#a0aec0' }} }}, 
                    y: {{ ticks: {{ color: '#a0aec0' }} }} 
                }}
            }};

            // 1. BIỂU ĐỒ VIETTEL HEATMAP
            const heatmapData = {js_heatmap_data};
            const maxDensity = {max_density};
            const hoursLabels = {js_hours_labels};
            const dowLabels = {js_dow_labels};
            
            new Chart(document.getElementById('chartHeatmap'), {{
                type: 'matrix',
                data: {{
                    datasets: [{{
                        label: 'Mật độ tải hệ thống',
                        data: heatmapData,
                        backgroundColor: function(context) {{
                            if (!context.dataset.data[context.dataIndex]) return 'transparent';
                            const value = context.dataset.data[context.dataIndex].v;
                            if (value === 0) return 'rgba(255, 255, 255, 0.05)'; 
                            const pct = value / maxDensity;
                            if (pct >= 0.8) return '#081d58';
                            if (pct >= 0.6) return '#225ea8';
                            if (pct >= 0.4) return '#41b6c4';
                            if (pct >= 0.2) return '#c7e9b4';
                            return '#ffffcc';
                        }},
                        borderColor: 'rgba(255,255,255,0.05)',
                        borderWidth: 1,
                        width: ({{chart}}) => {{ const w = chart.chartArea ? chart.chartArea.width : 300; return w / 24 - 1; }},
                        height: ({{chart}}) => {{ const h = chart.chartArea ? chart.chartArea.height : 100; return h / 7 - 1; }}
                    }}]
                }},
                options: {{
                    maintainAspectRatio: false,
                    responsive: true,
                    plugins: {{ 
                        legend: {{ display: false }},
                        title: {{ display: true, text: 'Ma trận tải hệ thống tuần hoàn', color: '#fff' }},
                        tooltip: {{
                            callbacks: {{
                                title: () => '',
                                label: (context) => {{
                                    const v = context.dataset.data[context.dataIndex];
                                    return `${{v.y}} lúc ${{v.x}}: ${{v.v.toFixed(1)}} Users`;
                                }}
                            }}
                        }}
                    }},
                    scales: {{
                        x: {{ type: 'category', labels: hoursLabels, ticks: {{ color: '#a0aec0', autoSkip: true, maxTicksLimit: 8 }} }},
                        y: {{ type: 'category', labels: dowLabels, ticks: {{ color: '#a0aec0' }} }}
                    }}
                }}
            }});

            // 2. BIỂU ĐỒ BAR
            new Chart(document.getElementById('chartPoor'), {{
                type: 'bar',
                data: {{
                    labels: labels,
                    datasets: [{{
                        label: 'Số khu vực kém (< -110 dBm)', data: {js_poor_cells},
                        backgroundColor: isForecast.map(f => f ? 'rgba(245, 101, 101, 0.4)' : '#f56565')
                    }}]
                }},
                options: {{ ...commonOptions, plugins: {{ title: {{ display: true, text: 'Cảnh báo vùng chất lượng kém', color: '#fff' }} }} }}
            }});

            // 3. BIỂU ĐỒ LINE + FORECAST TREND: USER DENSITY
            new Chart(document.getElementById('chartDensity'), {{
                type: 'line',
                data: {{
                    labels: labels,
                    datasets: [{{
                        label: 'User Density', data: {js_density},
                        borderColor: '#38b2ac', backgroundColor: 'rgba(56, 178, 172, 0.2)',
                        fill: true, pointStyle: pointStyles, tension: 0.3,
                        segment: {{ borderDash: segmentStyles }}
                    }}]
                }},
                options: {{ ...commonOptions, plugins: {{ title: {{ display: true, text: 'Xu hướng User Density & Dự báo 3h tới', color: '#fff' }} }} }}
            }});

            // 4. BIỂU ĐỒ LINE + FORECAST TREND: AVG RSRP
            new Chart(document.getElementById('chartRsrp'), {{
                type: 'line',
                data: {{
                    labels: labels,
                    datasets: [{{
                        label: 'Avg RSRP (dBm)', data: {js_rsrp},
                        borderColor: '#ecc94b', backgroundColor: 'rgba(236, 201, 75, 0.2)',
                        fill: true, pointStyle: pointStyles, tension: 0.3,
                        segment: {{ borderDash: segmentStyles }}
                    }}]
                }},
                options: {{ ...commonOptions, plugins: {{ title: {{ display: true, text: 'Biến động Avg RSRP & Dự báo', color: '#fff' }} }} }}
            }});
        </script>
        """
        
        parts = html_content.rsplit("</body>", 1)
        
        if len(parts) == 2:
            html_content = f"{parts[0]}{dashboard_injection}</body>{parts[1]}"
            with open(output_file, "w", encoding="utf-8") as f:
                f.write(html_content)
            print("✅ Đã tiêm thành công bảng điều khiển có nút bật/tắt và giữ nguyên Map gốc!")
        else:
            print("❌ Không tìm thấy thẻ </body> để vá dữ liệu.")
            
    except Exception as e:
        print(f"❌ Lỗi trong quá trình kết xuất hoặc vá HTML: {str(e)}")

if __name__ == "__main__":
    main()