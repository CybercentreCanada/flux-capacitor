package cccs.fluxcapacitor

import org.apache.spark.sql.Row

object Implicits {
  implicit class AsRow(row: Row) {
    def getFieldAs[T](col: String): T = {
      val parts = col.split('.')

      if (parts.length > 1) {
        parts.init
          .foldLeft(row) {
            case (row, part) => {
              row.getAs[Row](part)
            }
          }
          .getAs[T](parts.last)

      } else {
        row.getAs[T](col)
      }
    }
  }

}
