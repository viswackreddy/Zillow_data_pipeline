import http.client
import json
import csv
from datetime import datetime
import os
from pathlib import Path

def fetch_tax_assessment_history():
    """Fetch tax assessment history from Zillow API"""
    conn = http.client.HTTPSConnection("zillow-com1.p.rapidapi.com")
    
    headers = {
        'x-rapidapi-key': "0404f55699msh953b4c68e71b6b6p165e7bjsn6c0e212854a4",
        'x-rapidapi-host': "zillow-com1.p.rapidapi.com"
    }
    
    print("Fetching tax assessment history from Zillow API...")
    conn.request("GET", "/valueHistory/taxAssessment", headers=headers)
    res = conn.getresponse()
    data = res.read()
    return json.loads(data.decode("utf-8"))

def save_to_csv(data, filename):
    """Save JSON data to CSV file"""
    try:
        # Check if data is a list of records
        if isinstance(data, list):
            if len(data) == 0:
                raise ValueError("No tax assessment data found in response")
            
            # Extract fieldnames from first record
            fieldnames = data[0].keys()
            
            with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(data)
        
        # Handle single record response
        elif isinstance(data, dict):
            with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=data.keys())
                writer.writeheader()
                writer.writerow(data)
        
        print(f"Success! CSV saved to: {filename}")
        
    except Exception as e:
        print(f"Error saving CSV: {str(e)}")

def main():
    try:
        # Fetch data from API
        json_data = fetch_tax_assessment_history()
        
        # Create filename with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        downloads_path = Path.home() / "Downloads"
        filename = downloads_path / f"zillow_tax_history_{timestamp}.csv"
        
        # Save to CSV
        save_to_csv(json_data, filename)
        
    except json.JSONDecodeError:
        print("Error: Invalid JSON response from API")
    except Exception as e:
        print(f"An error occurred: {str(e)}")
    finally:
        print("API request completed")

if __name__ == "__main__":
    main()