public class NumTest {
  public static void main(String[] a){
    String ev = "{\"vehicle\": \"51B-123\", \"driver\": \"\", \"event_t\": 1750000000, \"emit_t\": 1780600000.123, \"x\": 106.701, \"y\": 10.782, \"speed\": 0.0}";
    System.out.println("event_t="+topk.TopKJob.num(ev,"event_t"));
    System.out.println("emit_t="+topk.TopKJob.num(ev,"emit_t"));
    System.out.println("x="+topk.TopKJob.num(ev,"x"));
    System.out.println("y="+topk.TopKJob.num(ev,"y"));
  }
}
