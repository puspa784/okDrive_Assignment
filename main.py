from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from pydantic import BaseModel
import asyncio
import random
import os

app = FastAPI(title="okDriver Fleet Dashboard", version="1.0.0")

# Auto-create directories
os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

# Database Setup (SQLite for demo - easily upgradable to MySQL)
DATABASE_URL = "sqlite:///./okdriver.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# Event Model
class Event(Base):
    __tablename__ = "events"
    id = Column(Integer, primary_key=True, index=True)
    driver_id = Column(String, index=True)
    event_type = Column(String)  # speeding, harsh_braking, drowsiness
    speed = Column(Float)
    timestamp = Column(DateTime)

Base.metadata.create_all(bind=engine)

# Pydantic models
class EventIn(BaseModel):
    driver_id: str
    event_type: str
    speed: float

# WebSocket clients
connected_clients = []

async def save_event_and_broadcast(driver_id: str, event_type: str, speed: float):
    """Save event to DB and broadcast to all WebSocket clients"""
    db = SessionLocal()
    try:
        event = Event(driver_id=driver_id, event_type=event_type, speed=speed)
        db.add(event)
        db.commit()
        
        # Prepare broadcast message
        event_data = f"{driver_id},{event_type},{speed}"
        
        # Send to all connected clients
        disconnected = []
        for client in connected_clients[:]:  # Copy list to avoid modification during iteration
            try:
                await client.send_text(event_data)
            except:
                disconnected.append(client)
        
        # Clean up disconnected clients
        for client in disconnected:
            connected_clients.remove(client)
            
    finally:
        db.close()

@app.post("/ingest")
async def ingest_event(event: EventIn):
    """REST API to manually ingest driver events"""
    await save_event_and_broadcast(event.driver_id, event.event_type, event.speed)
    return {"status": "ingested", "driver_id": event.driver_id}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time dashboard updates"""
    await websocket.accept()
    connected_clients.append(websocket)
    print(f"🟢 WebSocket connected. Total clients: {len(connected_clients)}")
    
    try:
        while True:
            # Keep connection alive
            await websocket.receive_text()
    except WebSocketDisconnect:
        connected_clients.remove(websocket)
        print(f"🔴 WebSocket disconnected. Total clients: {len(connected_clients)}")

async def generate_dummy_events():
    """Generate realistic driver events every 2-4 seconds"""
    print("🚀 Starting dummy event generator...")
    
    while True:
        # Simulate 5 different drivers
        driver_id = f"driver_{random.randint(1, 5)}"
        event_type = random.choice(["speeding", "harsh_braking", "drowsiness"])
        speed = round(random.uniform(50, 120), 1)
        
        print(f"📦 Generated: {driver_id} - {event_type} - {speed}km/h")
        await save_event_and_broadcast(driver_id, event_type, speed)
        
        # Random interval 2-4 seconds (realistic event frequency)
        await asyncio.sleep(random.uniform(2, 4))

@app.on_event("startup")
async def startup_event():
    """Start event generator on application startup"""
    asyncio.create_task(generate_dummy_events())

@app.get("/", response_class=HTMLResponse)
async def get_dashboard():
    """Serve the live dashboard"""
    return """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>okDriver - Live Fleet Monitoring Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { 
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; 
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }
        .container { max-width: 1400px; margin: 0 auto; }
        h1 { 
            color: white; 
            text-align: center; 
            margin-bottom: 30px; 
            font-size: 2.5rem;
            text-shadow: 0 2px 4px rgba(0,0,0,0.3);
        }
        #status { 
            padding: 12px 20px; 
            background: #10b981; 
            color: white; 
            border-radius: 8px; 
            text-align: center; 
            margin-bottom: 20px;
            font-weight: 500;
        }
        .video-feed { 
            background: #1f2937; 
            height: 300px; 
            border-radius: 12px; 
            display: flex; 
            align-items: center; 
            justify-content: center; 
            color: white; 
            font-size: 1.2rem; 
            margin-bottom: 30px;
            box-shadow: 0 10px 25px rgba(0,0,0,0.2);
        }
        .video-feed video { width: 100%; height: 100%; border-radius: 12px; }
        .metrics { 
            display: grid; 
            grid-template-columns: repeat(auto-fit, minmax(250px, 1fr)); 
            gap: 20px; 
            margin-bottom: 30px; 
        }
        .metric { 
            background: rgba(255,255,255,0.95); 
            padding: 25px; 
            border-radius: 12px; 
            text-align: center; 
            box-shadow: 0 8px 32px rgba(0,0,0,0.1);
            transition: all 0.3s ease;
        }
        .metric:hover { transform: translateY(-5px); box-shadow: 0 15px 40px rgba(0,0,0,0.2); }
        .metric h2 { font-size: 2.5rem; color: #1f2937; margin-bottom: 8px; }
        .metric p { color: #6b7280; font-weight: 500; text-transform: uppercase; letter-spacing: 1px; }
        .alert { 
            background: linear-gradient(45deg, #ef4444, #dc2626) !important; 
            color: white !important;
            animation: pulse 1s infinite, shake 0.5s;
        }
        @keyframes pulse { 0%, 100% { transform: scale(1); } 50% { transform: scale(1.05); } }
        @keyframes shake { 0%, 100% { transform: translateX(0); } 25% { transform: translateX(-5px); } 75% { transform: translateX(5px); } }
        .charts { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
        .chart-container { background: rgba(255,255,255,0.95); padding: 20px; border-radius: 12px; box-shadow: 0 8px 32px rgba(0,0,0,0.1); }
        .api-docs { text-align: center; margin-top: 30px; }
        .api-docs a { color: white; text-decoration: none; padding: 10px 20px; background: rgba(255,255,255,0.2); border-radius: 25px; }
    </style>
</head>
<body>
    <div class="container">
        <h1>🚗 okDriver Live Fleet Dashboard</h1>
        <div id="status">🔄 Connecting to WebSocket...</div>
        
        <div class="video-feed">
            <video width="100%" height="300" autoplay loop muted playsinline>
                <source src="https://archive.org/download/PexelsVideos1717670/PexelsVideos1717670-480p.mp4" type="video/mp4">
                <!-- Backup racing video -->
                <source src="https://commondatastorage.googleapis.com/gtv-videos-bucket/sample/BigBuckBunny.mp4" type="video/mp4">
            </video>
        </div>
        
        <div class="metrics">
            <div class="metric">
                <h2 id="total-trips">18</h2>
                <p>Total Trips</p>
            </div>
            <div class="metric">
                <h2 id="live-drivers">8</h2>
                <p>Live Drivers</p>
            </div>
            <div class="metric">
                <h2 id="violations">23</h2>
                <p>Violations</p>
            </div>
            <div class="metric">
                <h2 id="risk-score">72</h2>
                <p>Risk Score</p>
            </div>
        </div>
        
        <div class="charts">
            <div class="chart-container">
                <canvas id="eventsChart"></canvas>
            </div>
            <div class="chart-container">
                <canvas id="speedChart"></canvas>
            </div>
        </div>
        
        <div class="api-docs">
            <p>📚 <a href="/docs" target="_blank">API Documentation</a> | <a href="/redoc" target="_blank">Redoc</a></p>
        </div>
    </div>

    <script>
        // WebSocket connection
        const ws = new WebSocket(`ws://${location.host}/ws`);
        let violations = 23, riskScore = 72;
        
        // Initialize charts
        const ctx1 = document.getElementById('eventsChart').getContext('2d');
        const ctx2 = document.getElementById('speedChart').getContext('2d');
        
        const eventsChart = new Chart(ctx1, {
            type: 'doughnut',
            data: { labels: ['Speeding', 'Harsh Braking', 'Drowsiness'], datasets: [{ data: [0,0,0], backgroundColor: ['#ef4444', '#f59e0b', '#8b5cf6'] }] },
            options: { responsive: true, plugins: { legend: { position: 'bottom' } } }
        });
        
        const speedChart = new Chart(ctx2, {
            type: 'line',
            data: { labels: [], datasets: [{ label: 'Speed (km/h)', data: [], borderColor: '#10b981', backgroundColor: 'rgba(16,185,129,0.1)', tension: 0.4, fill: true }] },
            options: { responsive: true, scales: { y: { beginAtZero: true, max: 140 } } }
        });

        // WebSocket event handlers
        ws.onopen = () => {
            document.getElementById('status').textContent = '🟢 LIVE - WebSocket Connected | Events Streaming';
            document.getElementById('status').style.background = '#10b981';
        };
        
        ws.onerror = () => {
            document.getElementById('status').textContent = '🔴 WebSocket Error - Check Console (F12)';
            document.getElementById('status').style.background = '#ef4444';
        };
        
        ws.onmessage = (event) => {
            const [driverId, eventType, speed] = event.data.split(',');
            const speedNum = parseFloat(speed);
            console.log(`📦 ${driverId}: ${eventType} (${speed}km/h)`);
            
            // Update violations
            violations++;
            document.getElementById('violations').textContent = violations;
            
            // Speed alert (>80km/h)
            if (speedNum > 80) {
                const violationsDiv = document.querySelector('.metric:nth-child(3)');
                violationsDiv.classList.add('alert');
                setTimeout(() => violationsDiv.classList.remove('alert'), 5000);
            }
            
            // Risk score (every 3 violations)
            if (violations % 3 === 0) {
                riskScore += 5;
                document.getElementById('risk-score').textContent = riskScore;
            }
            
            // Update charts
            const eventIndex = ['speeding', 'harsh_braking', 'drowsiness'].indexOf(eventType);
            if (eventIndex !== -1) {
                eventsChart.data.datasets[0].data[eventIndex]++;
                eventsChart.update('none');
            }
            
            const time = new Date().toLocaleTimeString();
            speedChart.data.labels.push(time);
            speedChart.data.datasets[0].data.push(speedNum);
            
            if (speedChart.data.labels.length > 15) {
                speedChart.data.labels.shift();
                speedChart.data.datasets[0].data.shift();
            }
            speedChart.update('none');
        };
    </script>
</body>
</html>
    """

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=True)
