* Abstract  
* Introduction  
  * Motivation  
  * Objectives  
  * Scope and Limitations  
  * Thesis Structure  
* Theoretical Background  
  * Data streaming (2.3.1)  
  * Data Storage (2.3.2)  
  * Data Processing   
  * Lakehouse (2.3.3)  
  * Benchmark Metrics (2.3.4)  
  * LLM  
* Related Works  
  * Benchmarking Tools (phần 3.1)  
  * Benchmarking Methodology (phần 3.2)  
  * Engine Comparisons (phần mở đầu chương related works)  
* Architecture Benchmark  
  * Experimental Setup (5.1 \+ 5.2)  
  * Dataset (5.3)  
  * Results and Discussion (5.4 \+ 5.5)  
* System Design (follow theo C4 model)  
  * Context: platform là một khối hidden, chủ yếu mô tả những actor (loại user nào) sẽ tham gia / sử dụng hệ thống  
  * Container: deep dive vào platform và cụ thể hóa tech stack trong đó là gì  
  * Component: Mô tả trong từng tool đó, sẽ có các module logic gì được thiết kế để chạy trong đó (cách setup dashboard theo bố cục như nào, về cách setup alert, ai bot như nào)  
  * Code: Phần này có thể bỏ qua  
* System Evaluation:   
  * Datasets: Nêu schema và stats cơ bản của dataset (lấy từ đâu, dữ liệu bao nhiêu ngày, kích thước rồi values distribution như nào)  
  * Experimental Setup   
    * Setup vps, setup local cho phần ai bot  
    * Nêu cách benchmark cho từng phase (về latency, về pipeline metrics, dashboard metrics for alert)  
* Results and Discussion  
  * Ingestion Benchmark (chapter 6\)  
  * Pipeline Processing Results  
  * Dashboard & AI-bot Results     
* Conclusion and Future Works  
* References  
* Appendix (Chapter 7\)