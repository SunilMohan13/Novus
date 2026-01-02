#!/bin/bash
# Novus Architecture Video Generator - Setup and Run Script
# This script installs dependencies and generates the video

set -e  # Exit on error

echo "═══════════════════════════════════════════════════════════════"
echo "   NOVUS ARCHITECTURE VIDEO GENERATOR - SETUP & RUN"
echo "═══════════════════════════════════════════════════════════════"
echo ""

# Check if Python is installed
if ! command -v python3 &> /dev/null; then
    echo "❌ ERROR: Python 3 is not installed!"
    echo "Please install Python 3.8 or higher from python.org"
    exit 1
fi

echo "✅ Python 3 found: $(python3 --version)"

# Check if FFmpeg is installed
if ! command -v ffmpeg &> /dev/null; then
    echo "⚠️  WARNING: FFmpeg is not installed!"
    echo ""
    echo "FFmpeg is required for video generation."
    echo "Installation instructions:"
    echo ""
    echo "  macOS:   brew install ffmpeg"
    echo "  Ubuntu:  sudo apt install ffmpeg"
    echo "  Windows: choco install ffmpeg"
    echo ""
    read -p "Do you want to continue anyway? (y/N) " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        exit 1
    fi
else
    echo "✅ FFmpeg found: $(ffmpeg -version | head -n1)"
fi

echo ""
echo "───────────────────────────────────────────────────────────────"
echo "  STEP 1: Installing Python Dependencies"
echo "───────────────────────────────────────────────────────────────"
echo ""

# Install Python dependencies
pip3 install -r requirements_video.txt

echo ""
echo "───────────────────────────────────────────────────────────────"
echo "  STEP 2: Verifying Image Files"
echo "───────────────────────────────────────────────────────────────"
echo ""

# Check if images directory exists
if [ ! -d "images" ]; then
    echo "❌ ERROR: 'images' directory not found!"
    exit 1
fi

# Check for required images
required_images=(
    "traditional RAG.png"
    "Agentic RAG.png"
    "Agentic RAG Flow.png"
    "Dynamic Metadata Extraction.png"
    "Ingestion pipeline.png"
    "Novus Architecture.png"
    "RAG Architecture.png"
)

missing_images=()
for img in "${required_images[@]}"; do
    if [ ! -f "images/$img" ]; then
        missing_images+=("$img")
    else
        echo "✅ Found: $img"
    fi
done

if [ ${#missing_images[@]} -gt 0 ]; then
    echo ""
    echo "❌ ERROR: Missing required images:"
    for img in "${missing_images[@]}"; do
        echo "   - $img"
    done
    exit 1
fi

echo ""
echo "───────────────────────────────────────────────────────────────"
echo "  STEP 3: Generating Video"
echo "───────────────────────────────────────────────────────────────"
echo ""
echo "🎬 Starting video generation..."
echo "This will take 5-10 minutes depending on your system."
echo ""

# Run the video generator
python3 create_architecture_video.py

echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "   ✅ VIDEO GENERATION COMPLETE!"
echo "═══════════════════════════════════════════════════════════════"
echo ""
echo "📹 Output file: novus_architecture_video.mp4"
echo ""
echo "Next steps:"
echo "  • Play the video: open novus_architecture_video.mp4"
echo "  • Share on YouTube, Vimeo, or internal platforms"
echo "  • Customize: edit create_architecture_video.py"
echo ""
echo "For help, see: README_VIDEO.md"
echo ""

