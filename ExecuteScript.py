# ExecuteScript Processor (Python)

import json
import java.io
from org.apache.nifi.processor.io import StreamCallback
from org.apache.nifi.components.state import Scope

class PyStreamCallback(StreamCallback):
    def __init__(self):
        pass
        
    def process(self, inputStream, outputStream):
        # Read input
        reader = java.io.BufferedReader(java.io.InputStreamReader(inputStream, "UTF-8"))
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
        
        # Process CSV data
        if len(lines) > 0:
            header = lines[0].split(',')
            processed_lines = []
            
            # Add trip_type based on file name
            filename = flowFile.getAttribute('filename')
            if 'yellow' in filename:
                header.append('trip_type')
                processed_lines.append(','.join(header))
                
                for i in range(1, len(lines)):
                    parts = lines[i].split(',')
                    # Assuming RatecodeID is at index X (adjust based on actual schema)
                    if len(parts) > 8:  # Adjust index as needed
                        parts.append(parts[8])  # RatecodeID
                    processed_lines.append(','.join(parts))
                    
            elif 'green' in filename:
                # trip_type already exists for green
                processed_lines = lines
                
            elif 'fhv' in filename:
                header.append('trip_type')
                processed_lines.append(','.join(header))
                
                for i in range(1, len(lines)):
                    parts = lines[i].split(',')
                    if len(parts) > 4:  # Adjust index as needed
                        parts.append(parts[4])  # SR_Flag
                    processed_lines.append(','.join(parts))
            
            # Write output
            writer = java.io.PrintWriter(java.io.OutputStreamWriter(outputStream, "UTF-8"))
            for line in processed_lines:
                writer.println(line)
            writer.flush()
            writer.close()

flowFile = session.get()
if flowFile != None:
    try:
        flowFile = session.write(flowFile, PyStreamCallback())
        session.transfer(flowFile, REL_SUCCESS)
    except Exception as e:
        log.error("Error processing file: {}", str(e))
        session.transfer(flowFile, REL_FAILURE)