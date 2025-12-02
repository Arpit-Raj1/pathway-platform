# Project Setup Guide

## Prerequisites

- Python 3.x installed
- pip package manager

## Installation

1. **Install Dependencies**

   ```bash
   pip install -r requirements.txt
   ```

2. **Set Environment Variable**

   Set your Gemini API key as an environment variable:

   **Windows (Command Prompt):**
   ```cmd
   set GEMINI_API_KEY=your_api_key_here
   ```

   **Windows (PowerShell):**
   ```powershell
   $env:GEMINI_API_KEY="your_api_key_here"
   ```

   **Linux/Mac:**
   ```bash
   export GEMINI_API_KEY=your_api_key_here
   ```

   Replace `your_api_key_here` with your actual Gemini API key.

## Running the Application

This project consists of two main components that need to be run separately:

### 1. Research Endpoint (Flask Server)

Navigate to the Research_Endpoint directory and run the Flask server:

```bash
cd Research_Endpoint
python Research_Endpoint.py
```

The Flask server will start and listen for incoming requests.

### 2. Content Updater

In a new terminal window, navigate to the Content_Updater directory and run:

```bash
cd Content_Updater
python Content_Updater.py
```

## Notes

- Make sure both services are running simultaneously for the application to work properly
- The Flask server (Research_Endpoint) should be started first before running Content_Updater
- Check the console output of each service for any error messages or connection issues

