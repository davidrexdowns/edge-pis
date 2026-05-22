use clap::Parser;
use gstreamer as gst;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    #[arg(short, long, default_value_t = 0)]
    camera: usize,

    #[arg(short, long, default_value = "256x256")]
    resolution: String,

    #[arg(short, long, default_value_t = 5000)]
    udp_port: u16,

    #[arg(long, default_value_t = 9000)]
    control_port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let args = Args::parse();

    gst::init()?;

    println!("🚀 Starting camera {} | Resolution: {} | UDP port: {} | Control port: {}", 
             args.camera, args.resolution, args.udp_port, args.control_port);

    let pipeline = start_pipeline(&args).await?;

    let pipeline_clone = pipeline.clone();
    tokio::spawn(async move {
        run_control_server(args.control_port, pipeline_clone).await;
    });

    println!("✅ Camera is running. Send 'start' or 'stop' to port {} to control it.", args.control_port);

    tokio::signal::ctrl_c().await?;
    
    pipeline.set_state(gst::State::Null)?;
    println!("Camera stopped.");

    Ok(())
}

async fn start_pipeline(args: &Args) -> anyhow::Result<gst::Pipeline> {
    let pipeline_str = format!(
        "libcamerasrc camera-name=cam{} ! \
         video/x-raw,width={},height={},format=RGB ! \
         videoscale ! videoconvert ! \
         x264enc tune=zerolatency speed-preset=ultrafast bitrate=800 ! \
         rtph264pay ! udpsink host=0.0.0.0 port={}",
        args.camera,
        args.resolution.split('x').next().unwrap(),
        args.resolution.split('x').nth(1).unwrap(),
        args.udp_port
    );

    let pipeline = gst::parse_launch(&pipeline_str)?.downcast::<gst::Pipeline>();
    pipeline.set_state(gst::State::Playing)?;
    Ok(pipeline)
}

async fn run_control_server(port: u16, pipeline: gst::Pipeline) {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await.unwrap();
    println!("Control server listening on port {}", port);

    loop {
        let (socket, addr) = listener.accept().await.unwrap();
        let pipeline = pipeline.clone();
        tokio::spawn(handle_client(socket, addr, pipeline));
    }
}

async fn handle_client(socket: TcpStream, addr: SocketAddr, pipeline: gst::Pipeline) {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();

    while reader.read_line(&mut line).await.is_ok() {
        let cmd = line.trim().to_lowercase();
        match cmd.as_str() {
            "start" => {
                let _ = pipeline.set_state(gst::State::Playing);
                println!("Camera started by {}", addr);
            }
            "stop" => {
                let _ = pipeline.set_state(gst::State::Paused);
                println!("Camera stopped by {}", addr);
            }
            _ => println!("Unknown command from {}: {}", addr, cmd),
        }
        line.clear();
    }
}