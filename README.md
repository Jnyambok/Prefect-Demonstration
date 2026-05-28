# Prefect Tutorial

This tutorial guides you through setting up a Prefect project with a Python virtual environment, upgrading pip, and logging into Prefect Cloud.

## Step 1: Create a Python Virtual Environment

Create a virtual environment to isolate your project's dependencies:

```bash
python -m venv myenv
```

## Step 2: Activate the Virtual Environment

Activate the virtual environment (on Windows PowerShell):


```powershell
.\myenv\Scripts\Activate.ps1
```

## Step 3: Upgrade Pip

Upgrade pip to the latest version:

```bash
python -m pip install --upgrade pip
```

## Step 4: Install Prefect

Install Prefect in your virtual environment:

```bash
pip install prefect
```

## Step 5: Login to Prefect Cloud

Authenticate with Prefect Cloud:

```bash
prefect cloud login
```

Follow the prompts to enter your API key or authenticate via browser.

## Next Steps

Now you can create and run Prefect flows. See `my_pipeline.py` for an example.